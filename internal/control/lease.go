package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// leaseTTL is how long a node's name stays taken after its last heartbeat, and
// how long the node counts as online.
const leaseTTL = 15 * time.Second

var (
	// errNameTaken: another process has the name of this node.
	errNameTaken = errors.New("another live gateway has this node name; give each gateway a node of its own")
	errRaced     = errors.New("the node's heartbeat was written meanwhile")
)

// heartbeat is a node's entry in the nodes bucket: what it reports, and the
// lease of its name. One written before there were leases has no owner.
type heartbeat struct {
	Node
	Owner string `json:"owner,omitempty"`
	// Released is set by a node that stopped in good order: its name is free.
	Released bool `json:"released,omitempty"`
}

// lease is this process's hold on the name of its node. Every write replaces
// the entry that the process read or wrote last and no other, so that of two
// processes with one name only one goes on.
type lease struct {
	nodes      jetstream.KeyValue
	key, owner string
	revision   uint64 // of the entry it wrote
	// lost is since when reads have had an entry of another process that is
	// older than this one's.
	lost time.Time
	// unfenced writes heartbeats as versions before leases did, for
	// credentials that may not read the node's own entry.
	unfenced bool
}

// read returns the entry of the name, nil when there is none.
func (l *lease) read(ctx context.Context) (jetstream.KeyValueEntry, heartbeat, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var h heartbeat
	e, err := l.nodes.Get(ctx, l.key)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, h, nil
	}
	if err != nil {
		return nil, h, err
	}
	return e, h, json.Unmarshal(e.Value(), &h)
}

// write replaces the entry at revision, 0 for none. It returns errRaced when
// another write came first.
func (l *lease) write(ctx context.Context, h heartbeat, revision uint64) error {
	h.Owner = l.owner
	data, err := json.Marshal(h)
	if err != nil {
		return err
	}
	var written uint64
	switch {
	case l.unfenced:
		written, err = l.nodes.Put(ctx, l.key, data)
	case revision == 0:
		written, err = l.nodes.Create(ctx, l.key, data)
	default:
		written, err = l.nodes.Update(ctx, l.key, data, revision)
	}
	if errors.Is(err, jetstream.ErrKeyRevisionMismatch) || errors.Is(err, jetstream.ErrKeyExists) {
		return errRaced
	}
	if err == nil {
		l.revision, l.lost = written, time.Time{}
	}
	return err
}

// claim takes the name for this process. One that its last owner released, or
// that has no entry any more, is free at once. Any other is watched, which
// needs no two clocks to agree: another heartbeat means that its owner lives,
// and none for leaseTTL that it crashed.
func (l *lease) claim(ctx context.Context, n Node, logger *slog.Logger) error {
	var seen uint64
	var since time.Time
	for {
		e, h, err := l.read(ctx)
		if err != nil {
			return err
		}
		var revision uint64
		if e != nil {
			revision = e.Revision()
		}
		switch {
		case e == nil || h.Released || revision == seen && time.Since(since) >= leaseTTL:
			// Another process may have written since, or a replica that lags
			// behind have answered.
			if err := l.write(ctx, heartbeat{Node: n}, revision); !errors.Is(err, errRaced) {
				return err
			}
		case seen != 0 && revision > seen:
			return fmt.Errorf("node %q: %w", n.Node, errNameTaken)
		case revision != seen:
			seen, since = revision, time.Now()
			logger.Info("the node name was not released; waiting for a heartbeat of its owner or the end of its lease", slog.Duration("at_most", leaseTTL))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// renew writes a heartbeat. It returns errNameTaken once another process has
// the name.
func (l *lease) renew(ctx context.Context, h heartbeat) error {
	err := l.write(ctx, h, l.revision)
	if !errors.Is(err, errRaced) {
		return err
	}
	// Another process's entry, this one's own whose acknowledgement was lost,
	// or none in a bucket that was made anew.
	e, last, err := l.read(ctx)
	switch {
	case err != nil:
		return err
	case e == nil:
		return l.write(ctx, h, 0)
	case last.Owner == l.owner:
		return l.write(ctx, h, e.Revision())
	case e.Revision() < l.revision:
		// A replica that lags behind may have the owner from before. By the
		// time the lease would have ended, it is another one in a new bucket.
		if l.lost.IsZero() {
			l.lost = time.Now()
		}
		if time.Since(l.lost) < leaseTTL {
			return errRaced
		}
	}
	return fmt.Errorf("node %q: %w", h.Node.Node, errNameTaken)
}
