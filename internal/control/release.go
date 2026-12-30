package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// Release is a published policy. Revisions count up within a history, which
// is the life of one releases bucket: a bucket that was deleted and made anew
// counts from 1 again, in a later history.
type Release struct {
	Policy
	Revision uint64    `json:"revision"`
	At       time.Time `json:"at"`
	Actor    string    `json:"actor"`
	// History is when the bucket was made that Revision is of.
	History time.Time `json:"history,omitzero"`
}

// after reports whether r was published later than q.
func (r Release) after(q Release) bool {
	if !r.History.Equal(q.History) {
		return r.History.After(q.History)
	}
	return r.Revision > q.Revision
}

func decodeRelease(e jetstream.KeyValueEntry) (Release, error) {
	var r Release
	if err := json.Unmarshal(e.Value(), &r); err != nil {
		return r, err
	}
	r.Revision, r.At, r.History = e.Revision(), e.Created(), time.Time{}
	return r, nil
}

// history returns when the releases bucket was made and its last revision.
// The stream's leader answers, unlike a read of an entry, which any replica
// may answer, also one that lags behind or still has a deleted bucket.
func (s *Store) history(ctx context.Context) (made time.Time, last uint64, err error) {
	status, err := s.releases.Status(ctx)
	if err != nil {
		return time.Time{}, 0, err
	}
	info := status.(*jetstream.KeyValueBucketStatus).StreamInfo()
	return info.Created, info.State.LastSeq, nil
}

// latest reads the active release. It returns current itself, without asking
// for the history, when that is still the one.
func (s *Store) latest(ctx context.Context, current Release) (Release, error) {
	e, err := s.releases.Get(ctx, key)
	if err != nil {
		return Release{}, err
	}
	if e.Revision() == current.Revision && e.Created().Equal(current.At) {
		return current, nil
	}
	r, err := decodeRelease(e)
	if err != nil {
		return Release{}, err
	}
	var last uint64
	if r.History, last, err = s.history(ctx); err != nil {
		return Release{}, err
	}
	if r.Revision > last {
		return Release{}, fmt.Errorf("revision %d is not of the releases bucket, whose last is %d", r.Revision, last)
	}
	return r, nil
}

// staleAfter is how long a replica may answer with older releases before that
// is a failure.
const staleAfter = 10 * time.Second

var errOlder = errors.New("the releases bucket has an older release than the one applied, which stays; if the bucket was restored from a backup, restart the gateway to take it")

// follower decides which releases a gateway takes: later ones alone.
type follower struct {
	older time.Time // since when the bucket has answered with older ones
}

// take reports whether to install next in place of current. It returns
// errOlder when the bucket has had none but older ones for staleAfter.
func (f *follower) take(current, next Release) (bool, error) {
	if next.after(current) {
		f.older = time.Time{}
		return true, nil
	}
	if !current.after(next) {
		f.older = time.Time{}
		return false, nil
	}
	if f.older.IsZero() {
		f.older = time.Now()
	}
	if time.Since(f.older) < staleAfter {
		return false, nil
	}
	return false, errOlder
}
