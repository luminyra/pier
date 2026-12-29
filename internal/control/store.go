package control

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/luminyra/pier/internal/admission"
	"github.com/luminyra/pier/internal/config"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	key            = "current"
	maxPublication = 512 << 10
)

type Store struct {
	releases, drain, nodes, audit jetstream.KeyValue
}

// Open provisions buckets on the control process only. Gateways can use
// credentials without stream creation, publication or audit privileges.
func Open(ctx context.Context, js jetstream.JetStream, cfg *config.Config, provision bool) (*Store, error) {
	s := &Store{}
	for _, b := range []struct {
		target  *jetstream.KeyValue
		name    string
		history uint8
		ttl     time.Duration
	}{
		{&s.releases, "releases", 10, 0},
		{&s.drain, "drain", 1, 0},
		{&s.nodes, "nodes", 1, 5 * time.Minute},
		{&s.audit, "audit", 64, 0},
	} {
		name := cfg.Routes.Bucket + "_" + b.name
		var err error
		if provision {
			*b.target, err = js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: name, History: b.history, TTL: b.ttl, Replicas: cfg.Routes.Replicas})
		} else if b.target != &s.audit {
			*b.target, err = js.KeyValue(ctx, name)
		}
		if err != nil {
			return nil, err
		}
	}
	if provision {
		if _, err := s.releases.Get(ctx, key); errors.Is(err, jetstream.ErrKeyNotFound) {
			initialPolicy, err := initial(cfg)
			if err != nil {
				return nil, err
			}
			if _, err = s.Publish(ctx, cfg, "bootstrap", 0, initialPolicy); err != nil && !errors.Is(err, ErrConflict) {
				return nil, err
			}
		} else if err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *Store) Publish(ctx context.Context, cfg *config.Config, actor string, base uint64, p Policy) (uint64, error) {
	if _, err := p.Merge(cfg); err != nil {
		return 0, err
	}
	data, err := json.Marshal(Release{Policy: p, Actor: actor})
	if err != nil || len(data) > maxPublication {
		return 0, ErrInvalid
	}
	rev, err := s.releases.Update(ctx, key, data, base)
	if errors.Is(err, jetstream.ErrKeyRevisionMismatch) {
		return 0, ErrConflict
	}
	return rev, err
}

func release(e jetstream.KeyValueEntry) (Release, error) {
	var r Release
	if err := json.Unmarshal(e.Value(), &r); err != nil {
		return r, err
	}
	r.Revision, r.At = e.Revision(), e.Created()
	return r, nil
}

func (s *Store) Rollback(ctx context.Context, cfg *config.Config, actor string, base, revision uint64) (uint64, error) {
	if revision == 0 || revision >= base {
		return 0, ErrInvalid
	}
	e, err := s.releases.GetRevision(ctx, key, revision)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return 0, ErrConflict
	}
	if err != nil {
		return 0, err
	}
	r, err := release(e)
	if err != nil {
		return 0, err
	}
	return s.Publish(ctx, cfg, actor, base, r.Policy)
}

func nodeKey(node string) string { return base64.RawURLEncoding.EncodeToString([]byte(node)) }

type Node struct {
	Node            string          `json:"node"`
	Version         string          `json:"version"`
	Revision        uint64          `json:"revision"`
	Draining        bool            `json:"draining"`
	AppliedDrain    bool            `json:"applied_drain"`
	Online          bool            `json:"online"`
	Ready           bool            `json:"ready"`
	Connections     int             `json:"connections"`
	Pending         int             `json:"pending"`
	Requests        uint64          `json:"requests"`
	SeenAt          time.Time       `json:"seen_at"`
	Error           string          `json:"error"`
	Admission       admission.Stats `json:"admission"`
	IdentitySigning bool            `json:"identity_signing"`
}

type Cluster struct {
	Nodes    []Node    `json:"nodes"`
	Releases []Release `json:"releases"`
}

func (s *Store) SetDrain(ctx context.Context, node string, draining bool) error {
	k := nodeKey(node)
	if _, err := s.nodes.Get(ctx, k); errors.Is(err, jetstream.ErrKeyNotFound) {
		return ErrConflict
	} else if err != nil {
		return err
	}
	data, _ := json.Marshal(draining)
	_, err := s.drain.Put(ctx, k, data)
	return err
}

func (s *Store) desired(ctx context.Context, k string) (bool, error) {
	e, err := s.drain.Get(ctx, k)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var value bool
	err = json.Unmarshal(e.Value(), &value)
	return value, err
}

func (s *Store) heartbeat(ctx context.Context, n Node) error {
	data, _ := json.Marshal(n)
	_, err := s.nodes.Put(ctx, nodeKey(n.Node), data)
	return err
}

func (s *Store) Cluster(ctx context.Context) (Cluster, error) {
	c := Cluster{Nodes: []Node{}}
	entries, err := s.releases.History(ctx, key)
	if err != nil {
		return c, err
	}
	for _, e := range slices.Backward(entries) {
		r, err := release(e)
		if err != nil {
			return c, err
		}
		c.Releases = append(c.Releases, r)
	}
	if len(c.Releases) == 0 {
		return c, jetstream.ErrKeyNotFound
	}
	// Two finite snapshots keep the number of round trips independent of
	// the number of nodes. The desired state and its acknowledgement can
	// legitimately differ until the next heartbeat.
	drains := map[string]bool{}
	if err := snapshot(ctx, s.drain, func(e jetstream.KeyValueEntry) error {
		var draining bool
		if err := json.Unmarshal(e.Value(), &draining); err != nil {
			return err
		}
		drains[e.Key()] = draining
		return nil
	}); err != nil {
		return c, err
	}
	err = snapshot(ctx, s.nodes, func(e jetstream.KeyValueEntry) error {
		var n Node
		if err := json.Unmarshal(e.Value(), &n); err != nil {
			return err
		}
		if e.Key() != nodeKey(n.Node) {
			return ErrInvalid
		}
		n.SeenAt = e.Created()
		n.Online = time.Since(n.SeenAt) < 15*time.Second
		n.Ready = n.Ready && n.Online
		n.Draining = drains[e.Key()]
		c.Nodes = append(c.Nodes, n)
		return nil
	})
	slices.SortFunc(c.Nodes, func(a, b Node) int { return strings.Compare(a.Node, b.Node) })
	return c, err
}

func snapshot(ctx context.Context, kv jetstream.KeyValue, visit func(jetstream.KeyValueEntry) error) error {
	w, err := kv.WatchAll(ctx, jetstream.IgnoreDeletes())
	if err != nil {
		return err
	}
	defer w.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case e, ok := <-w.Updates():
			if !ok {
				return errors.New("snapshot watcher stopped")
			}
			if e == nil {
				return nil
			}
			if err := visit(e); err != nil {
				return err
			}
		}
	}
}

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

func (s *Store) Record(ctx context.Context, e Event) error {
	data, _ := json.Marshal(e)
	_, err := s.audit.Put(ctx, key, data)
	return err
}

func (s *Store) Audit(ctx context.Context) ([]Event, error) {
	out := []Event{}
	entries, err := s.audit.History(ctx, key)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return out, nil
	}
	if err != nil {
		return nil, err
	}
	for _, e := range slices.Backward(entries) {
		var ev Event
		if err = json.Unmarshal(e.Value(), &ev); err != nil {
			return nil, err
		}
		ev.At = e.Created()
		out = append(out, ev)
	}
	return out, nil
}
