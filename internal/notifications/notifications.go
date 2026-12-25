// Package notifications sends webhooks when objects change, in the format of Tigris's object notifications.
package notifications

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Event names, as Tigris documents them. It also has OBJECT_TRANSITIONED, which needs lifecycle rules, and those aren't emulated.
const (
	CreatedPut       = "OBJECT_CREATED_PUT"
	CreatedMultipart = "OBJECT_CREATED_MULTIPART"
	CreatedCopy      = "OBJECT_CREATED_COPY"
	Deleted          = "OBJECT_DELETED"
	Renamed          = "OBJECT_RENAME"
)

// Event is one change to one object.
type Event struct {
	EventVersion string `json:"eventVersion"`
	EventSource  string `json:"eventSource"`
	EventName    string `json:"eventName"`
	EventTime    string `json:"eventTime"`
	Bucket       string `json:"bucket"`
	Object       Object `json:"object"`

	// For filters only; not sent.
	ContentType  string    `json:"-"`
	LastModified time.Time `json:"-"`
}

// Object is what an event says about its object.
type Object struct {
	Key  string `json:"key"`
	Size int64  `json:"size"`
	ETag string `json:"eTag"`
}

// Webhook is where to send a bucket's events.
type Webhook struct {
	Bucket string // every bucket, if blank
	URL    string
	Filter Filter
	// Token is sent as a bearer token. Otherwise Username and Password are sent as basic auth, if either is set.
	Token, Username, Password string
}

// Options say how deliveries are attempted and remembered.
type Options struct {
	Timeout time.Duration
	// RetryWaits are the pauses before each retry. After the last one, the delivery has failed.
	RetryWaits []time.Duration
	// History is how many finished deliveries are kept, to look at and replay.
	History int
	// Transport sends the requests. It is http.DefaultTransport if nil, and tests give their own.
	Transport http.RoundTripper
}

// maxInFlight limits how many requests are open at once.
const maxInFlight = 16

// Dispatcher delivers events in the background. Each delivery is a file, so that one that isn't finished carries on after a restart.
type Dispatcher struct {
	dir      string
	webhooks []Webhook
	options  Options
	client   *http.Client
	slots    chan struct{}
	stopping chan struct{}
	pending  sync.WaitGroup

	mu         sync.Mutex
	closed     bool
	deliveries map[string]*Delivery
	order      []string // IDs, oldest first
}

// New opens the deliveries in a directory, which it makes if it isn't there, and carries on with any that aren't finished. The
// dispatcher must be closed.
func New(dir string, webhooks []Webhook, options Options) (*Dispatcher, error) {
	d := &Dispatcher{
		dir:      dir,
		webhooks: webhooks,
		options:  options,
		client: &http.Client{
			Timeout:   options.Timeout,
			Transport: options.Transport,
			// A redirect isn't a 2xx, so it counts as a failure.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		slots:      make(chan struct{}, maxInFlight),
		stopping:   make(chan struct{}),
		deliveries: map[string]*Delivery{},
	}
	if err := d.load(); err != nil {
		return nil, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.prune()
	for _, id := range d.order {
		if one := d.deliveries[id]; one.Status == Pending {
			w, found := d.webhook(one)
			if !found {
				one.Status, one.NextAttemptAt, one.Problem = Failed, nil, "its webhook is no longer configured"
				d.save(one)
				continue
			}
			slog.Info("carrying on with a webhook", "delivery", id, "key", one.Payload.Events[0].Object.Key)
			d.pending.Go(func() { d.deliver(w, one) })
		}
	}
	return d, nil
}

// Publish saves an event for every webhook that wants it, and returns without waiting for any to be sent.
func (d *Dispatcher) Publish(e Event) {
	e.EventVersion, e.EventSource = "1", "tigris"
	e.EventTime = time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return
	}
	for _, w := range d.webhooks {
		if (w.Bucket == "" || w.Bucket == e.Bucket) && w.Filter.Match(e) {
			d.start(w, Payload{Events: []Event{e}}, "")
		}
	}
}

// start needs the lock.
func (d *Dispatcher) start(w Webhook, payload Payload, replayOf string) *Delivery {
	now := time.Now().UTC()
	one := &Delivery{
		// The time comes first, so that they sort by age.
		ID: fmt.Sprintf("%016x-%s", now.UnixNano(), strings.ToLower(rand.Text()[:8])), Status: Pending, URL: w.URL, WebhookBucket: w.Bucket,
		CreatedAt: now, NextAttemptAt: &now, ReplayOf: replayOf, Attempts: []Attempt{}, Payload: payload,
	}
	d.deliveries[one.ID] = one
	d.order = append(d.order, one.ID)
	d.save(one)
	d.pending.Go(func() { d.deliver(w, one) })
	return one
}

// Close lets requests in flight finish. What is waiting to be sent or retried stays saved, for the next New.
func (d *Dispatcher) Close() {
	d.mu.Lock()
	if !d.closed {
		d.closed = true
		close(d.stopping)
	}
	d.mu.Unlock()
	d.pending.Wait()
}

func (d *Dispatcher) isStopping() bool {
	select {
	case <-d.stopping:
		return true
	default:
		return false
	}
}

// deliver tries until it is heard, or there are no retries left. Only it changes a delivery that is pending, and with the lock.
func (d *Dispatcher) deliver(w Webhook, one *Delivery) {
	log := slog.With("delivery", one.ID, "event", one.Payload.Events[0].EventName, "key", one.Payload.Events[0].Object.Key, "url", w.URL)
	body, err := json.Marshal(one.Payload)
	if err != nil {
		log.Error("webhook can't be sent", "error", err)
		return
	}
	for {
		select {
		case <-time.After(time.Until(*one.NextAttemptAt)):
		case <-d.stopping:
			return
		}
		select {
		case d.slots <- struct{}{}:
		case <-d.stopping:
			return
		}
		if d.isStopping() { // as select takes either, if it could take both
			<-d.slots
			return
		}
		attempt := d.post(w, body)
		<-d.slots

		d.mu.Lock()
		one.Attempts = append(one.Attempts, attempt)
		tries := len(one.Attempts)
		switch {
		case attempt.Error == "":
			one.Status, one.NextAttemptAt = Delivered, nil
			log.Info("webhook delivered", "attempt", tries)
		case tries > len(d.options.RetryWaits):
			one.Status, one.NextAttemptAt, one.Problem = Failed, nil, "it has no retries left"
			log.Error("webhook failed, with no retries left", "attempt", tries, "error", attempt.Error)
		default:
			wait := d.options.RetryWaits[tries-1]
			next := time.Now().UTC().Add(wait)
			one.NextAttemptAt = &next
			log.Warn("webhook failed", "attempt", tries, "retry_in", wait, "error", attempt.Error)
		}
		done := one.Status != Pending
		d.save(one)
		if done {
			d.prune()
		}
		d.mu.Unlock()
		if done {
			return
		}
	}
}

func (d *Dispatcher) post(w Webhook, body []byte) Attempt {
	start := time.Now()
	status, answer, err := d.send(w, body)
	a := Attempt{At: start.UTC(), DurationMS: time.Since(start).Milliseconds(), StatusCode: status, Response: answer}
	if err != nil {
		a.Error = err.Error()
	}
	return a
}

func (d *Dispatcher) send(w Webhook, body []byte) (status int, answer string, err error) {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, w.URL, bytes.NewReader(body))
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	if w.Token != "" {
		req.Header.Set("Authorization", "Bearer "+w.Token)
	} else if w.Username != "" || w.Password != "" {
		req.SetBasicAuth(w.Username, w.Password)
	}
	res, err := d.client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = res.Body.Close() }()
	start, _ := io.ReadAll(io.LimitReader(res.Body, 1024))
	_, _ = io.CopyN(io.Discard, res.Body, 64<<10) // so that the connection can be used again
	if res.StatusCode < 200 || res.StatusCode > 299 {
		err = fmt.Errorf("answered %d", res.StatusCode)
	}
	return res.StatusCode, strings.ToValidUTF8(string(start), "\uFFFD"), err
}
