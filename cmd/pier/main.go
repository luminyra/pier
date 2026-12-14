// Command pier is the long-connection gateway of an instant messaging
// platform.
//
//	pier -config pier.yaml        serve
//	pier check -config pier.yaml  validate the configuration and exit
//	pier version                  print the version
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime/debug"

	"github.com/luminyra/pier/internal/app"
	"github.com/luminyra/pier/internal/config"
	"github.com/luminyra/srv"
)

func main() {
	srv.Main(func(ctx context.Context) error { return run(ctx, os.Args[1:], os.Stdout, nil) })
}

func run(ctx context.Context, args []string, stdout io.Writer, lookup func(string) (string, bool)) error {
	command := ""
	if len(args) > 0 {
		command = args[0]
	}
	switch command {
	case "check":
		return check(args[1:], stdout, lookup)
	case "version":
		_, err := fmt.Fprintln(stdout, version())
		return err
	}
	return app.Run(ctx, args, app.Options{Version: version(), Lookup: lookup})
}

func check(args []string, stdout io.Writer, lookup func(string) (string, bool)) error {
	program, _ := app.Program(lookup)
	program.Output = stdout
	cfg, err := program.Load[config.Config](args)
	if errors.Is(err, flag.ErrHelp) {
		return err
	}
	if err != nil {
		return srv.UsageError(err)
	}
	_, err = fmt.Fprintf(stdout, "configuration ok: node %s, %d services\n", cfg.NodeID(lookup, nil), len(cfg.Services))
	return err
}

func version() string {
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" {
		return info.Main.Version
	}
	return "devel"
}
