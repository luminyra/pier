package app

import (
	"log/slog"
	"math"
	"time"

	"github.com/luminyra/dove"
	dovenats "github.com/luminyra/dove/nats"
	"github.com/luminyra/obs/oteldove"
	"github.com/luminyra/obs/telemetry"
	"github.com/luminyra/pier/internal/config"
	"github.com/luminyra/resil"
	ward "github.com/luminyra/ward/sdk"
	"github.com/nats-io/nats.go/jetstream"
)

// newEventConsumer returns the consumer that gives ward's events to events.
// pier's nodes share one durable, which starts with the events published from
// its creation on: a kick of a session that ended before is moot. While
// ward's stream is missing, pier serves on without its events, instead of
// dropping every connection.
func newEventConsumer(js jetstream.JetStream, cfg config.Events, events ward.Events, ins *telemetry.Instruments, logger *slog.Logger) (*dove.Consumer, error) {
	src, err := dovenats.NewSubscriber(dovenats.Config{
		JS: js, Stream: cfg.Stream,
		Consumer: func(c *jetstream.ConsumerConfig) { c.DeliverPolicy = jetstream.DeliverNewPolicy },
	}, dovenats.Subscription{Topic: ward.Subjects(cfg.SubjectPrefix, ""), Group: cfg.Group}, dovenats.SubscriberOptions{Logger: logger})
	if err != nil {
		return nil, err
	}
	return ward.NewConsumer(src, events, dove.ConsumerConfig{
		Concurrency: 4, Middleware: []dove.Middleware{oteldove.Middleware(ins)}, Logger: logger,
		// An event is never given up while its handling fails: a lost one
		// would leave a disabled user connected.
		MaxAttempts: math.MaxInt32, Backoff: resil.Retry{Delay: time.Second, MaxDelay: 5 * time.Minute, Jitter: 0.2},
	}), nil
}
