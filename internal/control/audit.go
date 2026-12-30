package control

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/luminyra/pier/internal/config"
	"github.com/nats-io/nats.go/jetstream"
)

// Event is one record of the audit log.
type Event struct {
	At       time.Time `json:"at"`
	Actor    string    `json:"actor"`
	Action   string    `json:"action"`
	Node     string    `json:"node"`
	User     string    `json:"user"`
	Device   string    `json:"device"`
	Revision uint64    `json:"revision"`
	Result   string    `json:"result"`
}

// AuditPage is part of the audit log, newest first. Next, unless it is 0, is
// the before of the page after it.
type AuditPage struct {
	Events []Event `json:"events"`
	Next   uint64  `json:"next,omitempty"`
}

// maxAuditBytes bounds the audit log beside its retention: some 200000
// records, of which the oldest go first.
const maxAuditBytes = 64 << 20

// auditLog keeps the records in a stream of their own. Those of versions
// before it are in the audit bucket, the last 64, where they stay.
type auditLog struct {
	js              jetstream.JetStream
	stream, subject string
	bucket          jetstream.KeyValue
	// bucketOnly writes to the bucket as before, for credentials that may not
	// make the stream.
	bucketOnly bool
}

// openAudit makes the stream, or gives an existing one the retention of cfg.
func openAudit(ctx context.Context, js jetstream.JetStream, cfg *config.Config, bucket jetstream.KeyValue, logger *slog.Logger) *auditLog {
	a := &auditLog{js: js, bucket: bucket, stream: cfg.Routes.Bucket + "_audit_log", subject: "pier.control." + cfg.Routes.Bucket + ".audit"}
	// A server answers a request without permission not at all.
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	_, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name: a.stream, Description: "pier control's audit log", Subjects: []string{a.subject},
		MaxAge: cfg.Admin.AuditRetention, MaxBytes: maxAuditBytes, Discard: jetstream.DiscardOld,
		Replicas: cfg.Routes.Replicas, DenyDelete: true,
	})
	if err != nil {
		a.bucketOnly = true
		logger.Warn("cannot make the stream of the audit log; keeping the last 64 records only, until control may make it and restarts",
			slog.String("stream", a.stream), slog.Any("error", err))
	}
	return a
}

func (a *auditLog) record(ctx context.Context, e Event) error {
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	if a.bucketOnly {
		_, err = a.bucket.Put(ctx, key, data)
		return err
	}
	_, err = a.js.Publish(ctx, a.subject, data, jetstream.WithExpectStream(a.stream))
	return err
}

// page returns up to limit records from before the one at sequence before, or
// from the newest when that is 0. The last page also has those in the bucket.
func (a *auditLog) page(ctx context.Context, before uint64, limit int) (AuditPage, error) {
	page := AuditPage{Events: []Event{}}
	if !a.bucketOnly {
		var err error
		if page, err = a.read(ctx, before, uint64(limit)); err != nil || page.Next != 0 {
			return page, err
		}
	}
	old, err := a.fromBucket(ctx)
	if err != nil {
		return page, err
	}
	page.Events = append(page.Events, old...)
	// A version from before the stream may have run in between.
	slices.SortStableFunc(page.Events, func(a, b Event) int { return b.At.Compare(a.At) })
	return page, nil
}

func (a *auditLog) read(ctx context.Context, before, limit uint64) (AuditPage, error) {
	page := AuditPage{Events: []Event{}}
	stream, err := a.js.Stream(ctx, a.stream)
	if err != nil {
		return page, err
	}
	first, last := stream.CachedInfo().State.FirstSeq, stream.CachedInfo().State.LastSeq
	if before != 0 {
		last = min(last, before-1)
	}
	if stream.CachedInfo().State.Msgs == 0 || last < first {
		return page, nil
	}
	start := first
	if last-first >= limit {
		start = last - limit + 1
	}
	c, err := stream.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{
		DeliverPolicy: jetstream.DeliverByStartSequencePolicy, OptStartSeq: start, InactiveThreshold: 10 * time.Second})
	if err != nil {
		return page, err
	}
	batch, err := c.Fetch(int(last-start+1), jetstream.FetchMaxWait(3*time.Second))
	if err != nil {
		return page, err
	}
	var got uint64
	for m := range batch.Messages() {
		meta, err := m.Metadata()
		if err != nil {
			return page, err
		}
		var e Event
		if err := json.Unmarshal(m.Data(), &e); err != nil {
			return page, err
		}
		e.At, got = meta.Timestamp, meta.Sequence.Stream
		page.Events = append(page.Events, e)
	}
	if err := batch.Error(); err != nil {
		return page, err
	}
	if got != last {
		return page, errors.New("the audit log did not answer in time")
	}
	slices.Reverse(page.Events)
	if start > first {
		page.Next = start
	}
	return page, nil
}

func (a *auditLog) fromBucket(ctx context.Context) ([]Event, error) {
	entries, err := a.bucket.History(ctx, key)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []Event
	for _, e := range slices.Backward(entries) {
		var ev Event
		if err := json.Unmarshal(e.Value(), &ev); err != nil {
			return nil, err
		}
		ev.At = e.Created()
		out = append(out, ev)
	}
	return out, nil
}
