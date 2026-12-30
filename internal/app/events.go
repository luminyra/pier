package app

import (
	"context"
	"log/slog"
	"math"
	"strings"
	"time"

	"github.com/luminyra/dove"
	dovenats "github.com/luminyra/dove/nats"
	"github.com/luminyra/obs/oteldove"
	"github.com/luminyra/obs/telemetry"
	"github.com/luminyra/pier/internal/config"
	"github.com/luminyra/resil"
	ward "github.com/luminyra/ward/sdk/go"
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

// newEndedConsumer returns the consumer that tells ended what ward ended, for
// this node alone: each node checks the tokens that come to it. A node starts
// without a memory, so its durable is made anew each time and starts as far
// back as a token from before may last. The durable of a node that is gone
// goes after an hour.
func newEndedConsumer(js jetstream.JetStream, cfg config.Events, node string, ended *ward.Ended, logger *slog.Logger) (*dove.Consumer, error) {
	durable := EndedDurable(cfg.Group, node)
	src, err := dovenats.NewSubscriber(dovenats.Config{
		JS: js, Stream: cfg.Stream,
		Consumer: func(c *jetstream.ConsumerConfig) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			// There is none, most of the time. One that stays has the
			// subscription fail, which is logged and tried again.
			_ = js.DeleteConsumer(ctx, cfg.Stream, durable)
			since := ended.Since()
			c.DeliverPolicy, c.OptStartTime, c.InactiveThreshold = jetstream.DeliverByStartTimePolicy, &since, time.Hour
		},
	}, dovenats.Subscription{Topic: ward.Subjects(cfg.SubjectPrefix, ""), Group: durable, Durable: durable}, dovenats.SubscriberOptions{Logger: logger})
	if err != nil {
		return nil, err
	}
	return ward.NewConsumer(src, ended.Events(), dove.ConsumerConfig{Concurrency: 4, Logger: logger, Backoff: resil.Retry{Delay: time.Second, MaxDelay: 30 * time.Second, Jitter: 0.2}}), nil
}

// EndedDurable names the durable of newEndedConsumer, for NATS permissions.
func EndedDurable(group, node string) string {
	return group + "-ended-" + strings.Map(func(r rune) rune {
		if r == '/' || r == '\\' {
			return '-'
		}
		return r
	}, node)
}
