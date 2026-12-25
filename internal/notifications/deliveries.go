package notifications

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"
)

// The statuses of a delivery.
const (
	Pending   = "pending"
	Delivered = "delivered"
	Failed    = "failed"
)

var (
	ErrNoDelivery = errors.New("there is no such delivery")
	ErrPending    = errors.New("it is still being delivered")
	ErrNoWebhook  = errors.New("its webhook is no longer configured")
	ErrStopping   = errors.New("the emulator is stopping")
)

// Payload is the body of a webhook.
type Payload struct {
	Events []Event `json:"events"`
}

// Delivery is one event for one webhook, and how sending it has gone. It never has the webhook's token or password.
type Delivery struct {
	ID            string     `json:"id"`
	Status        string     `json:"status"`
	Problem       string     `json:"problem,omitempty"` // why it failed
	URL           string     `json:"url"`
	WebhookBucket string     `json:"webhookBucket,omitempty"`
	CreatedAt     time.Time  `json:"createdAt"`
	NextAttemptAt *time.Time `json:"nextAttemptAt,omitempty"`
	ReplayOf      string     `json:"replayOf,omitempty"`
	Attempts      []Attempt  `json:"attempts"`
	Payload       Payload    `json:"payload"`
}

// Attempt is one request.
type Attempt struct {
	At         time.Time `json:"at"`
	DurationMS int64     `json:"durationMs"`
	StatusCode int       `json:"statusCode,omitempty"` // none if there was no answer
	Response   string    `json:"response,omitempty"`   // the start of it
	Error      string    `json:"error,omitempty"`
}

// Query is which deliveries to list. Blank fields match any.
type Query struct {
	Status, Bucket, Event, Key string
	Limit                      int
}

// Deliveries lists them, newest first.
func (d *Dispatcher) Deliveries(q Query) []Delivery {
	d.mu.Lock()
	defer d.mu.Unlock()
	found := []Delivery{}
	for _, id := range slices.Backward(d.order) {
		if len(found) == q.Limit {
			break
		}
		one := d.deliveries[id]
		e := one.Payload.Events[0]
		if (q.Status == "" || q.Status == one.Status) && (q.Bucket == "" || q.Bucket == e.Bucket) &&
			(q.Event == "" || q.Event == e.EventName) && (q.Key == "" || q.Key == e.Object.Key) {
			found = append(found, one.copy())
		}
	}
	return found
}

// Delivery is one of them.
func (d *Dispatcher) Delivery(id string) (Delivery, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	one, found := d.deliveries[id]
	if !found {
		return Delivery{}, ErrNoDelivery
	}
	return one.copy(), nil
}

// Replay sends a finished delivery's payload again, as a new delivery with retries of its own. It uses the webhook's credentials as they
// are now.
func (d *Dispatcher) Replay(id string) (Delivery, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	one, found := d.deliveries[id]
	if !found {
		return Delivery{}, ErrNoDelivery
	}
	if d.closed {
		return Delivery{}, ErrStopping
	}
	if one.Status == Pending {
		return Delivery{}, ErrPending
	}
	w, found := d.webhook(one)
	if !found {
		return Delivery{}, ErrNoWebhook
	}
	return d.start(w, one.Payload, id).copy(), nil
}

// copy is safe to use without the lock.
func (one *Delivery) copy() Delivery {
	c := *one
	c.Attempts = slices.Clone(one.Attempts)
	return c
}

// webhook is the one that a saved delivery is for, by its URL and bucket, so that a new token or filter doesn't lose it.
func (d *Dispatcher) webhook(one *Delivery) (Webhook, bool) {
	at := slices.IndexFunc(d.webhooks, func(w Webhook) bool { return w.URL == one.URL && w.Bucket == one.WebhookBucket })
	if at < 0 {
		return Webhook{}, false
	}
	return d.webhooks[at], true
}

func (d *Dispatcher) path(id string) string { return filepath.Join(d.dir, id+".json") }

func (d *Dispatcher) load() error {
	if err := os.MkdirAll(d.dir, 0o700); err != nil {
		return err
	}
	files, err := os.ReadDir(d.dir)
	if err != nil {
		return err
	}
	for _, f := range files {
		if filepath.Ext(f.Name()) != ".json" {
			continue
		}
		data, err := os.ReadFile(filepath.Join(d.dir, f.Name()))
		if err != nil {
			return err
		}
		one := &Delivery{}
		if err := json.Unmarshal(data, one); err != nil {
			return fmt.Errorf("read the delivery %s: %w", f.Name(), err)
		}
		if one.ID+".json" != f.Name() || len(one.Payload.Events) == 0 || (one.Status == Pending && one.NextAttemptAt == nil) {
			return fmt.Errorf("read the delivery %s: it isn't one", f.Name())
		}
		d.deliveries[one.ID] = one
	}
	d.order = slices.Sorted(maps.Keys(d.deliveries))
	return nil
}

// save needs the lock. A delivery that can't be saved is still delivered.
func (d *Dispatcher) save(one *Delivery) {
	data, err := json.Marshal(one)
	if err == nil {
		err = os.WriteFile(d.path(one.ID)+".tmp", data, 0o600)
	}
	if err == nil {
		err = os.Rename(d.path(one.ID)+".tmp", d.path(one.ID))
	}
	if err != nil {
		slog.Error("couldn't save a webhook's delivery", "delivery", one.ID, "error", err)
	}
}

// prune forgets the oldest that are finished, past how many to keep. It needs the lock.
func (d *Dispatcher) prune() {
	finished := 0
	for _, one := range d.deliveries {
		if one.Status != Pending {
			finished++
		}
	}
	d.order = slices.DeleteFunc(d.order, func(id string) bool {
		if finished <= d.options.History || d.deliveries[id].Status == Pending {
			return false
		}
		finished--
		delete(d.deliveries, id)
		if err := os.Remove(d.path(id)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			slog.Warn("couldn't delete a webhook's delivery", "delivery", id, "error", err)
		}
		return true
	})
}
