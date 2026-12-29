package control

import (
	"errors"
	"testing"

	"github.com/luminyra/pier/internal/config"
)

func TestGatewayReload(t *testing.T) {
	g := Gateway{
		current: Release{Policy: Policy{Services: []Service{{ID: 1, Name: "chat"}}, Limits: config.Limits{MaxSessions: 1}}},
		apply:   func(*config.Config) error { return nil },
	}
	if err := g.Reload(&config.Config{Node: "west"}); err != nil {
		t.Fatal(err)
	}
	active := g.Config()
	if active.Node != "west" || len(active.Services) != 1 || active.Services[0].Name != "chat" || active.Limits.MaxSessions != 1 {
		t.Fatal("local reload replaced the published policy")
	}
	failed := errors.New("rejected")
	g.apply = func(*config.Config) error { return failed }
	if !errors.Is(g.Reload(&config.Config{}), failed) || g.Config() != active {
		t.Fatal("failed reload changed the active configuration")
	}
	g.draining = true
	if g.Check(t.Context()) == nil {
		t.Fatal("draining gateway passed its readiness check")
	}
}
