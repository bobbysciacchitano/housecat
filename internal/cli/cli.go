// Package cli is the emulator's commands.
package cli

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/spf13/cobra"

	"github.com/bobbysciacchitano/housecat/internal/config"
	"github.com/bobbysciacchitano/housecat/internal/handlers"
	"github.com/bobbysciacchitano/housecat/internal/notifications"
	"github.com/bobbysciacchitano/housecat/internal/s3err"
	"github.com/bobbysciacchitano/housecat/internal/sigv4"
	"github.com/bobbysciacchitano/housecat/internal/storage"
	"github.com/bobbysciacchitano/housecat/internal/version"
)

// NewRoot is the housecat command.
func NewRoot() *cobra.Command {
	root := &cobra.Command{
		Use:           "housecat",
		Short:         "A local emulator of Tigris object storage, with webhooks",
		Version:       version.Version,
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	path := root.PersistentFlags().String("config", "config.yml", "settings file")
	load := func(cmd *cobra.Command) (config.Config, error) {
		return config.Load(*path, cmd.Flags().Changed("config"))
	}
	root.AddCommand(
		&cobra.Command{
			Use: "serve", Short: "Run the emulator", Args: cobra.NoArgs,
			RunE: func(cmd *cobra.Command, _ []string) error {
				cfg, err := load(cmd)
				if err != nil {
					return err
				}
				return serve(cmd.Context(), cfg)
			},
		},
		&cobra.Command{
			Use: "health", Short: "Check that a running emulator is up, for container health checks", Args: cobra.NoArgs,
			RunE: func(cmd *cobra.Command, _ []string) error {
				cfg, err := load(cmd)
				if err != nil {
					return err
				}
				return health(cmd.Context(), cfg.Port)
			},
		},
	)
	return root
}

func health(ctx context.Context, port int) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d/health", port), nil)
	if err != nil {
		return err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		return fmt.Errorf("answered %d", res.StatusCode)
	}
	return nil
}

func serve(ctx context.Context, cfg config.Config) error {
	options := &slog.HandlerOptions{Level: cfg.Log.Level}
	var handler slog.Handler = slog.NewTextHandler(os.Stderr, options)
	if cfg.Log.Format == "json" {
		handler = slog.NewJSONHandler(os.Stderr, options)
	}
	slog.SetDefault(slog.New(handler))

	hooks, err := cfg.Hooks()
	if err != nil {
		return err
	}
	// The port comes first, so that a second emulator stops before it touches the first one's data.
	listener, err := net.Listen("tcp", net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port)))
	if err != nil {
		return err
	}
	defer func() { _ = listener.Close() }()
	store, err := storage.Open(cfg.DataDir)
	if err != nil {
		return fmt.Errorf("open the data directory %s: %w", cfg.DataDir, err)
	}
	defer func() { _ = store.Close() }()
	for _, name := range cfg.Buckets {
		if err := store.CreateBucket(name, ""); err != nil && !errors.Is(err, s3err.BucketAlreadyOwned) {
			return fmt.Errorf("make the bucket %q: %w", name, err)
		}
	}
	dispatcher, err := notifications.New(filepath.Join(cfg.DataDir, "deliveries"), hooks,
		notifications.Options{Timeout: cfg.Delivery.Timeout, RetryWaits: cfg.Delivery.RetryWaits, History: cfg.Delivery.History})
	if err != nil {
		return fmt.Errorf("open the webhook deliveries: %w", err)
	}
	defer dispatcher.Close()
	for _, h := range hooks {
		slog.Info("webhook", "bucket", h.Bucket, "url", h.URL)
	}

	server := &http.Server{
		Handler: handlers.New(handlers.Config{
			Store:            store,
			Verifier:         sigv4.Verifier{AccessKeyID: cfg.AccessKeyID, SecretAccessKey: cfg.SecretAccessKey},
			Publish:          dispatcher.Publish,
			Deliveries:       dispatcher,
			Strict:           cfg.Strict,
			Domains:          cfg.Domains,
			CORSAllowOrigins: cfg.CORSAllowOrigins,
		}),
		// Nothing limits a whole request, as an object can be large and a connection slow.
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}
	failed := make(chan error, 1)
	go func() { failed <- server.Serve(listener) }()
	slog.Info("listening", "address", listener.Addr().String(), "data", cfg.DataDir, "version", version.Version)
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	slog.Info("stopping")
	stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(stop); err != nil {
		return errors.Join(err, server.Close())
	}
	return nil
}
