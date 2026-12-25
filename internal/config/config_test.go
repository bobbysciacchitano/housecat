package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func load(t *testing.T, file string, environment map[string]string) (Config, error) {
	t.Helper()
	t.Chdir(t.TempDir()) // away from any .env
	for name, value := range environment {
		t.Setenv(name, value)
	}
	path := filepath.Join(t.TempDir(), "config.yml")
	if err := os.WriteFile(path, []byte(file), 0o600); err != nil {
		t.Fatal(err)
	}
	return Load(path, true)
}

func TestLoad(t *testing.T) {
	c, err := load(t, `
port: 9001
buckets: [one]
delivery: {retry_waits: [3s]}
webhooks:
  - bucket: one
    url: http://localhost:3000/a
    filter: WHERE `+"`key` REGEXP \"^images/\""+`
    token_env: A_TOKEN
`, map[string]string{"PORT": "9002", "BUCKETS": "one,two", "A_TOKEN": "t", "WEBHOOK_URL": "http://localhost:3000/b", "WEBHOOK_USERNAME": "jo", "WEBHOOK_PASSWORD": "p"})
	if err != nil {
		t.Fatal(err)
	}
	if c.Port != 9002 || len(c.Buckets) != 2 || c.Delivery.RetryWaits[0] != 3*time.Second || len(c.Delivery.RetryWaits) != 1 || c.Delivery.Timeout != 10*time.Second {
		t.Errorf("got %+v", c)
	}
	hooks, err := c.Hooks()
	if err != nil || len(hooks) != 2 || hooks[0].Token != "t" || len(hooks[0].Filter) != 1 || hooks[1].Username != "jo" || hooks[1].Password != "p" {
		t.Errorf("got %+v, %v", hooks, err)
	}
}

func TestLoadRefuses(t *testing.T) {
	for name, tt := range map[string]struct {
		file, want  string
		environment map[string]string
	}{
		"an unknown setting":               {"prot: 1", "prot", nil},
		"a secret that isn't set":          {"webhooks: [{url: 'http://a', token_env: NOT_SET}]", "NOT_SET", nil},
		"a URL without a scheme":           {"webhooks: [{url: 'localhost:3000'}]", "http://", nil},
		"a bad filter":                     {"webhooks: [{url: 'http://a', filter: 'WHERE x'}]", "unknown field", nil},
		"a token without a URL":            {"", "WEBHOOK_URL", map[string]string{"WEBHOOK_TOKEN": "t"}},
		"a token and a username":           {"", "not both", map[string]string{"WEBHOOK_URL": "http://a", "WEBHOOK_TOKEN": "t", "WEBHOOK_USERNAME": "u"}},
		"the same webhook with two tokens": {"webhooks: [{url: 'http://a'}]", "other credentials", map[string]string{"WEBHOOK_URL": "http://a", "WEBHOOK_TOKEN": "t"}},
		"a history of less than none":      {"delivery: {history: -1}", "history", nil},
		"a log format there isn't":         {"log: {format: xml}", "text or json", nil},
		"a port that is out of range":      {"port: 70000", "65535", nil},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := load(t, tt.file, tt.environment); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("got %v", err)
			}
		})
	}
}
