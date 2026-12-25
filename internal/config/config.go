// Package config reads the emulator's settings: defaults, then config.yml, then .env, then the environment, with later ones winning.
package config

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/url"
	"os"
	"time"

	"github.com/caarlos0/env/v11"
	"github.com/goccy/go-yaml"
	"github.com/joho/godotenv"

	"github.com/bobbysciacchitano/housecat/internal/notifications"
)

// Config is every setting.
type Config struct {
	Host    string `yaml:"host" env:"HOST"`
	Port    int    `yaml:"port" env:"PORT"`
	DataDir string `yaml:"data_dir" env:"DATA_DIR"`
	// Domains are the hosts that a bucket's name can come before, as in <bucket>.localhost.
	Domains []string `yaml:"domains" env:"DOMAINS"`
	// Buckets are made at startup if they don't exist.
	Buckets []string `yaml:"buckets" env:"BUCKETS"`
	// CORSAllowOrigins apply to a bucket with no CORS configuration of its own.
	CORSAllowOrigins []string `yaml:"cors_allow_origins" env:"CORS_ALLOW_ORIGINS"`

	// Strict refuses what works here but is thought not to on Tigris.
	Strict bool `yaml:"strict" env:"STRICT"`

	AccessKeyID     string `yaml:"-" env:"ACCESS_KEY_ID"`
	SecretAccessKey string `yaml:"-" env:"SECRET_ACCESS_KEY"`

	Log struct {
		Level  slog.Level `yaml:"level" env:"LOG_LEVEL"`
		Format string     `yaml:"format" env:"LOG_FORMAT"`
	} `yaml:"log"`

	Delivery struct {
		Timeout    time.Duration   `yaml:"timeout" env:"WEBHOOK_TIMEOUT"`
		RetryWaits []time.Duration `yaml:"retry_waits" env:"WEBHOOK_RETRY_WAITS"`
		History    int             `yaml:"history" env:"WEBHOOK_HISTORY"`
	} `yaml:"delivery"`

	Webhooks []Webhook `yaml:"webhooks"`
	// EnvWebhook is one more, for setups that only use the environment.
	EnvWebhook EnvWebhook `yaml:"-" envPrefix:"WEBHOOK_"`
}

// Webhook is one in config.yml. Its secrets are named there, and kept in the environment.
type Webhook struct {
	Bucket      string `yaml:"bucket"`
	URL         string `yaml:"url"`
	Filter      string `yaml:"filter"`
	TokenEnv    string `yaml:"token_env"`
	Username    string `yaml:"username"`
	PasswordEnv string `yaml:"password_env"`
}

// EnvWebhook is one in the environment.
type EnvWebhook struct {
	Bucket   string `env:"BUCKET"`
	URL      string `env:"URL"`
	Filter   string `env:"FILTER"`
	Token    string `env:"TOKEN"`
	Username string `env:"USERNAME"`
	Password string `env:"PASSWORD"`
}

func defaults() Config {
	c := Config{
		Host: "127.0.0.1", Port: 9000, DataDir: "data",
		Domains:          []string{"localhost"},
		CORSAllowOrigins: []string{"*"},
		AccessKeyID:      "housecat", SecretAccessKey: "housecat",
	}
	c.Log.Format = "text"
	c.Delivery.Timeout, c.Delivery.History = 10*time.Second, 1000
	for _, seconds := range []int{1, 2, 5, 10, 20, 30} {
		c.Delivery.RetryWaits = append(c.Delivery.RetryWaits, time.Duration(seconds)*time.Second)
	}
	return c
}

// Load reads and checks the settings. The file is optional unless required is set.
func Load(path string, required bool) (Config, error) {
	c := defaults()
	if err := godotenv.Load(); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return Config{}, errors.New("couldn't read .env: each line must be NAME=value") // The cause could quote a secret.
	}
	f, err := os.Open(path)
	switch {
	case err == nil:
		defer func() { _ = f.Close() }()
		if err := yaml.NewDecoder(f, yaml.Strict()).Decode(&c); err != nil && !errors.Is(err, io.EOF) {
			return Config{}, fmt.Errorf("%s: %w", path, err)
		}
	case required || !errors.Is(err, fs.ErrNotExist):
		return Config{}, err
	}
	if err := env.Parse(&c); err != nil {
		return Config{}, err
	}
	if _, err := c.Hooks(); err != nil {
		return Config{}, err
	}
	return c, c.validate()
}

func (c Config) validate() error {
	var errs []error
	if c.Port < 0 || c.Port > 65535 {
		errs = append(errs, fmt.Errorf("port must be from 0 to 65535, got %d", c.Port))
	}
	if c.DataDir == "" {
		errs = append(errs, errors.New("data_dir is required"))
	}
	if c.AccessKeyID == "" || c.SecretAccessKey == "" {
		errs = append(errs, errors.New("ACCESS_KEY_ID and SECRET_ACCESS_KEY are required"))
	}
	if c.Log.Format != "text" && c.Log.Format != "json" {
		errs = append(errs, fmt.Errorf("log format must be text or json, got %q", c.Log.Format))
	}
	if c.Delivery.Timeout <= 0 {
		errs = append(errs, errors.New("delivery timeout must be more than 0"))
	}
	if c.Delivery.History < 0 {
		errs = append(errs, errors.New("delivery history can't be less than 0"))
	}
	return errors.Join(errs...)
}

// Hooks are the webhooks from the file and the environment, with their secrets.
func (c Config) Hooks() ([]notifications.Webhook, error) {
	var hooks []notifications.Webhook
	var errs []error
	add := func(name, filter string, w notifications.Webhook) {
		if u, err := url.Parse(w.URL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			errs = append(errs, fmt.Errorf("%s: the URL must start with http:// or https://", name))
		}
		if w.Token != "" && (w.Username != "" || w.Password != "") {
			errs = append(errs, fmt.Errorf("%s: use a token or a username and password, not both", name))
		}
		var err error
		if w.Filter, err = notifications.ParseFilter(filter); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", name, err))
		}
		for _, other := range hooks {
			// A delivery that is saved finds its webhook again by these.
			if other.URL == w.URL && other.Bucket == w.Bucket && (other.Token != w.Token || other.Username != w.Username || other.Password != w.Password) {
				errs = append(errs, fmt.Errorf("%s: another webhook has the same bucket and URL, with other credentials", name))
			}
		}
		hooks = append(hooks, w)
	}
	for i, w := range c.Webhooks {
		name := fmt.Sprintf("webhooks[%d]", i)
		secret := func(variable string) string {
			if variable == "" {
				return ""
			}
			value := os.Getenv(variable)
			if value == "" {
				errs = append(errs, fmt.Errorf("%s: the environment variable %s isn't set", name, variable))
			}
			return value
		}
		add(name, w.Filter, notifications.Webhook{Bucket: w.Bucket, URL: w.URL, Token: secret(w.TokenEnv), Username: w.Username, Password: secret(w.PasswordEnv)})
	}
	if e := c.EnvWebhook; e.URL != "" {
		add("WEBHOOK_URL", e.Filter, notifications.Webhook{Bucket: e.Bucket, URL: e.URL, Token: e.Token, Username: e.Username, Password: e.Password})
	} else if e.Token != "" || e.Filter != "" || e.Bucket != "" {
		errs = append(errs, errors.New("WEBHOOK_URL is needed with the other WEBHOOK_ settings"))
	}
	return hooks, errors.Join(errs...)
}
