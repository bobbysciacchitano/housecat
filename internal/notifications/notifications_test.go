package notifications

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestFilter(t *testing.T) {
	e := Event{EventName: CreatedPut, Object: Object{Key: "images/cat.png", Size: 2048}, ContentType: "image/png",
		LastModified: time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)}
	tests := map[string]bool{
		"":                                        true,
		"WHERE `key` REGEXP \"^images\"":          true,
		"WHERE `key` REGEXP \"\\.png$\"":          true,
		"WHERE `key` REGEXP \"^videos\"":          false,
		"`key` = 'images/cat.png'":                true,
		"WHERE `Event-Type` = \"OBJECT_DELETED\"": false,
		"where `event-type` in (\"OBJECT_DELETED\", \"OBJECT_CREATED_PUT\")":                  true,
		"WHERE `Content-Type` NOT IN (\"text/plain\", \"text/html\")":                         true,
		"WHERE `Content-Type` NOT IN (\"image/png\")":                                         false,
		"WHERE `Content-Length` > 1024 AND `Content-Length` <= 2048":                          true,
		"WHERE `Content-Length` > 1024 AND `Content-Length` != 2048":                          false,
		"WHERE `Last-Modified` > \"2026-01-15T08:30:00Z\" AND `Content-Type` = \"image/png\"": true,
		"WHERE `Last-Modified` < \"2026-01-15T08:30:00Z\"":                                    false,
	}
	for text, want := range tests {
		f, err := ParseFilter(text)
		if err != nil {
			t.Errorf("%s: %v", text, err)
		} else if got := f.Match(e); got != want {
			t.Errorf("%s: got %t", text, got)
		}
	}
	for _, text := range []string{
		"WHERE", "WHERE `size` = 1", "WHERE `key`", "WHERE `key` =", "WHERE `key` LIKE \"a\"", "WHERE `key` = \"a\" OR `key` = \"b\"",
		"WHERE `key` IN \"a\"", "WHERE `key` IN (\"a\"", "WHERE `key` REGEXP \"(\"", "WHERE `Content-Length` > \"big\"",
		"WHERE `Content-Length` REGEXP \"1\"", "WHERE `Last-Modified` > \"yesterday\"", "WHERE `key` = \"a\" AND", "WHERE `key` = \"a\" ;", "WHERE `key` NOT \"a\"",
	} {
		if _, err := ParseFilter(text); err == nil {
			t.Errorf("%s: no error", text)
		}
	}
}

type transport func(*http.Request) (*http.Response, error)

func (f transport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestDelivery(t *testing.T) {
	waits := []time.Duration{time.Second, 5 * time.Second}
	tests := map[string]struct {
		statuses []int // 0 never answers
		want     []time.Duration
	}{
		"heard first time":          {[]int{200}, []time.Duration{0}},
		"any 2xx will do":           {[]int{204}, []time.Duration{0}},
		"a 5xx is tried again":      {[]int{503, 204}, []time.Duration{0, time.Second}},
		"and so is a 4xx":           {[]int{401, 204}, []time.Duration{0, time.Second}},
		"and a redirect":            {[]int{302, 204}, []time.Duration{0, time.Second}},
		"and one that takes over":   {[]int{0, 204}, []time.Duration{0, 11 * time.Second}},
		"until there are none left": {[]int{500, 500, 500, 204}, []time.Duration{0, time.Second, 6 * time.Second}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				var got []time.Duration
				app := transport(func(r *http.Request) (*http.Response, error) {
					status := tt.statuses[len(got)]
					got = append(got, time.Since(start))
					if status == 0 {
						<-r.Context().Done()
						return nil, r.Context().Err()
					}
					res := httptest.NewRecorder()
					res.Header().Set("Location", "http://app/other")
					res.WriteHeader(status)
					return res.Result(), nil
				})
				d := startDispatcher(t, dir, []Webhook{{URL: "http://app/hook"}}, Options{Timeout: 10 * time.Second, RetryWaits: waits, History: 10, Transport: app})
				d.Publish(Event{EventName: CreatedPut, Bucket: "a"})
				time.Sleep(time.Minute)
				d.Close()
				one := d.Deliveries(Query{Limit: 1})[0]
				if last := tt.statuses[len(tt.want)-1]; (one.Status == Delivered) != (last/100 == 2) || one.NextAttemptAt != nil || len(one.Attempts) != len(got) || one.Attempts[len(got)-1].StatusCode != last {
					t.Errorf("recorded %+v", one)
				}
				if !slices.Equal(got, tt.want) {
					t.Errorf("tried after %v, want %v", got, tt.want)
				}
			})
		})
	}
}

func TestWhatIsSent(t *testing.T) {
	var mu sync.Mutex
	got := map[string]string{}
	var body []byte
	app := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		got[r.URL.Path] = r.Header.Get("Authorization")
		body, _ = io.ReadAll(r.Body)
	}))
	defer app.Close()
	filter, err := ParseFilter("WHERE `Event-Type` = \"OBJECT_DELETED\"")
	if err != nil {
		t.Fatal(err)
	}
	d := startDispatcher(t, t.TempDir(), []Webhook{
		{URL: app.URL + "/token", Token: "secret"},
		{URL: app.URL + "/basic", Username: "jo", Password: "pass", Bucket: "a"},
		{URL: app.URL + "/open", Bucket: "a"},
		{URL: app.URL + "/other-bucket", Bucket: "b"},
		{URL: app.URL + "/filtered", Filter: filter},
	}, Options{Timeout: time.Second, History: 10})
	d.Publish(Event{EventName: CreatedPut, Bucket: "a", Object: Object{Key: "k", Size: 3, ETag: "abc"}, ContentType: "text/plain"})
	until(t, func() bool { return len(d.Deliveries(Query{Status: Delivered, Limit: 10})) == 3 })
	d.Close()
	d.Publish(Event{Bucket: "a"}) // too late, and no panic
	if len(got) != 3 || got["/token"] != "Bearer secret" || got["/basic"] != "Basic am86cGFzcw==" || got["/open"] != "" {
		t.Errorf("got %v", got)
	}
	var sent struct{ Events []map[string]any }
	if err := json.Unmarshal(body, &sent); err != nil || len(sent.Events) != 1 {
		t.Fatalf("got %s", body)
	}
	at, _ := sent.Events[0]["eventTime"].(string)
	if _, err := time.Parse(time.RFC3339, at); err != nil {
		t.Error(err)
	}
	want := `{"events":[{"eventVersion":"1","eventSource":"tigris","eventName":"OBJECT_CREATED_PUT","eventTime":"T","bucket":"a","object":{"key":"k","size":3,"eTag":"abc"}}]}`
	if s := strings.Replace(string(body), at, "T", 1); s != want {
		t.Errorf("got %s\nwant %s", s, want)
	}
}

func startDispatcher(t *testing.T, dir string, webhooks []Webhook, options Options) *Dispatcher {
	t.Helper()
	d, err := New(dir, webhooks, options)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func until(t *testing.T, done func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !done(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("it never happened")
		}
	}
}

func TestCarriesOnAfterARestart(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		begin := time.Now()
		var mu sync.Mutex
		var got []string
		answer := func(status int) transport {
			return func(r *http.Request) (*http.Response, error) {
				mu.Lock()
				defer mu.Unlock()
				got = append(got, time.Since(begin).String()+" "+r.Header.Get("Authorization"))
				res := httptest.NewRecorder()
				res.WriteHeader(status)
				return res.Result(), nil
			}
		}
		options := Options{Timeout: time.Second, RetryWaits: []time.Duration{time.Minute, time.Minute}, History: 10}
		options.Transport = answer(503)
		gone := Webhook{URL: "http://gone"}
		d := startDispatcher(t, dir, []Webhook{{URL: "http://app", Token: "old"}, gone}, options)
		d.Publish(Event{EventName: CreatedPut, Bucket: "a"})
		time.Sleep(time.Second)
		d.Close() // It doesn't wait out the minute.
		if time.Since(begin) != time.Second || len(got) != 2 {
			t.Fatalf("closed after %v: %v", time.Since(begin), got)
		}
		got = nil

		options.Transport = answer(204)
		// The token has changed, and the other webhook has been taken out.
		d = startDispatcher(t, dir, []Webhook{{URL: "http://app", Token: "new"}}, options)
		time.Sleep(2 * time.Minute)
		d.Close()
		if want := []string{"1m0s Bearer new"}; !slices.Equal(got, want) {
			t.Errorf("got %v, want %v", got, want)
		}
		for _, one := range d.Deliveries(Query{Limit: 10}) {
			if want := map[string]string{"http://app": Delivered, "http://gone": Failed}[one.URL]; one.Status != want {
				t.Errorf("%s is %s", one.URL, one.Status)
			}
		}
	})
}

func TestReplayAndHistory(t *testing.T) {
	var mu sync.Mutex
	var bodies []string
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		body, _ := io.ReadAll(r.Body)
		bodies = append(bodies, string(body))
		w.WriteHeader(http.StatusTeapot)
		_, _ = w.Write([]byte("no coffee"))
	}))
	defer app.Close()
	dir := t.TempDir()
	d := startDispatcher(t, dir, []Webhook{{URL: app.URL, Token: "secret"}}, Options{Timeout: time.Second, History: 2})
	failed := func() int { return len(d.Deliveries(Query{Status: Failed, Limit: 10})) }
	d.Publish(Event{EventName: CreatedPut, Bucket: "a", Object: Object{Key: "k"}})
	until(t, func() bool { return failed() == 1 })
	first := d.Deliveries(Query{Key: "k", Limit: 10})[0]
	if a := first.Attempts[0]; a.StatusCode != http.StatusTeapot || a.Response != "no coffee" {
		t.Errorf("got %+v", a)
	}
	again, err := d.Replay(first.ID)
	if err != nil || again.ReplayOf != first.ID || again.ID == first.ID {
		t.Fatalf("got %+v, %v", again, err)
	}
	until(t, func() bool { return failed() == 2 })
	if len(bodies) != 2 || bodies[0] != bodies[1] {
		t.Errorf("sent %q", bodies)
	}
	if _, err := d.Replay("../../etc/passwd"); err != ErrNoDelivery {
		t.Errorf("got %v", err)
	}
	d.Publish(Event{EventName: Deleted, Bucket: "a"})
	until(t, func() bool { return len(d.Deliveries(Query{Event: Deleted, Status: Failed, Limit: 1})) == 1 })
	if _, err := d.Delivery(first.ID); err != ErrNoDelivery {
		t.Errorf("the oldest is still there: %v", err)
	}
	d.Close()
	files, _ := os.ReadDir(dir)
	if len(files) != 2 {
		t.Errorf("%d files", len(files))
	}
	for _, f := range files {
		if data, _ := os.ReadFile(filepath.Join(dir, f.Name())); strings.Contains(string(data), "secret") {
			t.Error("the token was saved")
		}
	}
}
