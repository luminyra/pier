package app

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/luminyra/dove"
	dovenats "github.com/luminyra/dove/nats"
	"github.com/luminyra/obs/oteldove"
	"github.com/luminyra/obs/telemetry"
	"github.com/luminyra/pier/internal/config"
	ward "github.com/luminyra/ward/sdk"
	"github.com/nats-io/nats.go/jetstream"
)

// eventSource subscribes to the events that ward publishes to JetStream.
type eventSource struct {
	js     jetstream.JetStream
	cfg    config.Events
	ins    *telemetry.Instruments
	logger *slog.Logger
	// retry is the first wait after a failed subscription; zero is a second.
	retry time.Duration
}

// subscribe returns the subscription of pier's nodes to every event, one
// durable that they share, which starts with the events published from its
// creation on: a kick of a session that ended before is moot. While ward
// has not created its stream, it tries again, waiting up to 30 seconds
// between tries; it returns nil when ctx ends first.
func (s eventSource) subscribe(ctx context.Context) *dovenats.Source {
	wait := s.retry
	if wait <= 0 {
		wait = time.Second
	}
	for {
		src, err := dovenats.NewSubscription(dovenats.Config{
			JS: s.js, Stream: s.cfg.Stream,
			Consumer: func(c *jetstream.ConsumerConfig) { c.DeliverPolicy = jetstream.DeliverNewPolicy },
		}, dovenats.Subscription{Topic: ward.Subjects(s.cfg.SubjectPrefix), Group: s.cfg.Group})
		if err == nil {
			s.logger.Info("consuming ward's events", slog.String("stream", s.cfg.Stream), slog.String("group", s.cfg.Group))
			return src
		}
		s.logger.Warn("ward's events not consumed yet; trying again", slog.String("stream", s.cfg.Stream),
			slog.Duration("in", wait), slog.Any("error", err))
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
		wait = min(2*wait, 30*time.Second)
	}
}

// consumeEvents gives ward's events to events until ctx ends. It is a
// srv.Worker: a consumer that stops on its own ends it with its error.
func consumeEvents(s eventSource, events ward.Events) func(context.Context) error {
	return func(ctx context.Context) error {
		src := s.subscribe(ctx)
		if src == nil {
			return nil
		}
		consumer := ward.NewConsumer(src, events, dove.ConsumerConfig{
			Concurrency: 4, Middleware: []dove.Middleware{oteldove.Middleware(s.ins)}, Logger: s.logger,
		})
		if err := consumer.Start(ctx); err != nil {
			_ = src.Close()
			return err
		}
		stopped := make(chan error, 1)
		go func() { stopped <- consumer.Wait() }()
		select {
		case err := <-stopped:
			_ = consumer.Close()
			return err
		case <-ctx.Done():
			shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if err := errors.Join(consumer.Shutdown(shutdown), consumer.Close()); err != nil {
				s.logger.Warn("ward's events consumer not stopped cleanly", slog.Any("error", err))
			}
			return nil
		}
	}
}
