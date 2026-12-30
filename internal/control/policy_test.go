package control

import (
	"errors"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/luminyra/moor"
	"github.com/luminyra/pier/internal/admission"
	"github.com/luminyra/pier/internal/config"
)

func testGateway(s *Store, node string, logger *slog.Logger) *Gateway {
	return &Gateway{Front: admission.New(&moor.Server{Node: node}, admission.Config{}), store: s, logger: logger,
		signing: func() bool { return false }, apply: func(*config.Config) error { return nil },
		lease: &lease{nodes: s.nodes, key: nodeKey(node), owner: "test"}}
}

// What the file says and the release decides otherwise is named; what it
// leaves out or has the same is not.
func TestOverridden(t *testing.T) {
	defaults := config.Limits{Rate: 20, Burst: 40, MaxSessions: 1000000}
	chat := []config.Service{{ID: 1, Name: "chat", Timeout: time.Second}}
	g := Gateway{
		current: Release{Policy: Policy{Services: []Service{{ID: 1, Name: "chat", TimeoutMS: 1000}}, Limits: config.Limits{Rate: 5, Burst: 1, MaxSessions: 1}}},
		apply:   func(*config.Config) error { return nil },
	}
	for _, tc := range []struct {
		local config.Config
		want  []string
	}{
		{config.Config{Limits: defaults}, nil},
		{config.Config{Services: chat, Limits: config.Limits{Rate: 5, Burst: 1, MaxSessions: 1}}, nil},
		{config.Config{Services: []config.Service{{ID: 2, Name: "calls"}}, Limits: defaults}, []string{"services"}},
		{config.Config{Services: chat, Limits: config.Limits{Rate: 6, Burst: 40, MaxSessions: 1000000}}, []string{"limits"}},
	} {
		if err := g.Reload(&tc.local); err != nil {
			t.Fatal(err)
		}
		if got := g.Overridden(&tc.local); !slices.Equal(got, tc.want) {
			t.Errorf("%+v: %v, want %v", tc.local, got, tc.want)
		}
	}
}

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
