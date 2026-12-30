package pier_test

import (
	"context"
	"log/slog"

	dovenats "github.com/luminyra/dove/nats"
	pierapi "github.com/luminyra/pier/api"
	pier "github.com/luminyra/pier/sdk/go"
)

func Example() {
	ctx := context.Background()
	nc, err := dovenats.Connect(dovenats.Connection{URL: "nats://127.0.0.1:4222"}, dovenats.ConnectOptions{Name: "orders", Logger: slog.Default(), Retry: true})
	if err != nil {
		return
	}
	defer nc.Close()
	devices, err := pier.New(pier.Config{Conn: nc})
	if err != nil {
		return
	}
	// Tell every device of ada in the app shop that order 1001 shipped,
	// with service 20's method 1.
	_ = devices.Push(ctx, pierapi.Command(20, 1), []byte(`{"order":"1001","status":"shipped"}`), pier.User("shop", "ada"))

	// Whether to send an offline notification as well.
	routes, err := devices.Lookup(ctx, "shop", "ada")
	offline := err == nil && !pier.Foreground(routes)
	_ = offline // when true, notify through bell or beam too
}
