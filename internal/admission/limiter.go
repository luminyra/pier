// Package admission bounds how many connections pier holds: in all, from
// each source while they sign in and once they have, and of each user. A
// [Front] opens the client listeners, counts every connection there, and
// gives its place back when the connection closes, however it ends.
package admission

import (
	"errors"
	"net/http"
	"sync"
	"time"
)

// Limits are the most connections of each kind. Zero is no limit.
type Limits struct {
	// Total bounds the connections of this node, signed in or not.
	Total int
	// WaitingPerSource bounds those of one source that have not signed in.
	WaitingPerSource int
	// PerSource bounds those of one source that have.
	PerSource int
	// PerUser bounds the devices of one user or machine of an app. A device
	// that connects again is not refused for its connection of before, which
	// may take a while to end; with such ones a user has at most twice as
	// many connections.
	PerUser int
}

// Reason says which limit refused a connection. It labels metrics.
type Reason string

// The reasons of a refusal.
const (
	Total         Reason = "total"
	Waiting       Reason = "waiting"
	Source        Reason = "source"
	User          Reason = "user"
	UnknownSource Reason = "unknown_source"
)

// text is what the client is told.
func (r Reason) text() string {
	switch r {
	case Waiting:
		return "too many connections from this address are signing in"
	case Source:
		return "too many connections from this address"
	case User:
		return "too many connections of this account"
	case UnknownSource:
		return "the gateway did not say where the connection comes from"
	}
	return "too many connections"
}

// Error is a refusal by a limit. The client may try again later.
type Error struct{ Reason Reason }

func (e *Error) Error() string { return "pier: " + e.Reason.text() }

// HTTPStatus is what moor answers an upgrade that is refused with e.
func (e *Error) HTTPStatus() int {
	switch e.Reason {
	case Total:
		return http.StatusServiceUnavailable
	case UnknownSource:
		return http.StatusForbidden
	}
	return http.StatusTooManyRequests
}

// errClosed reports that the connection ended before it signed in.
var errClosed = errors.New("pier: the connection closed while it signed in")

// Stats are the connections that hold a place, for tests and /status.
type Stats struct {
	// Total are all of them, Waiting those that have not signed in.
	Total   int `json:"total"`
	Waiting int `json:"waiting"`
	// Sources and Users are how many different ones there are.
	Sources int `json:"sources"`
	Users   int `json:"users"`
}

// limiter counts the connections.
type limiter struct {
	limits  Limits
	refused func(Reason, map[Reason]int)
	now     func() time.Time

	mu      sync.Mutex
	total   int
	waiting map[string]int            // by source
	sources map[string]int            // by source
	users   map[string]map[string]int // by app and user, then by device
	pending int                       // the sum of waiting

	told   time.Time      // when refusals were last logged
	untold map[Reason]int // refusals since
}

// newLimiter returns a limiter that calls refused for every refusal, and at
// most once a minute with how many there were of each reason since the last.
func newLimiter(l Limits, refused func(Reason, map[Reason]int)) *limiter {
	return &limiter{limits: l, refused: refused, now: time.Now, untold: map[Reason]int{},
		waiting: map[string]int{}, sources: map[string]int{}, users: map[string]map[string]int{}}
}

func over(n, limit int) bool { return limit > 0 && n >= limit }

func less(m map[string]int, key string) {
	if m[key]--; m[key] <= 0 {
		delete(m, key)
	}
}

// refuse counts a refusal and returns it as an error.
func (l *limiter) refuse(r Reason) *Error {
	l.mu.Lock()
	l.untold[r]++
	var tell map[Reason]int
	if now := l.now(); now.Sub(l.told) >= time.Minute {
		tell, l.untold, l.told = l.untold, map[Reason]int{}, now
	}
	l.mu.Unlock()
	if l.refused != nil {
		l.refused(r, tell)
	}
	return &Error{Reason: r}
}

// enter gives a new connection of source a place among those that sign in.
func (l *limiter) enter(source string) (*place, *Error) {
	l.mu.Lock()
	switch {
	case over(l.total, l.limits.Total):
		l.mu.Unlock()
		return nil, l.refuse(Total)
	case over(l.waiting[source], l.limits.WaitingPerSource):
		l.mu.Unlock()
		return nil, l.refuse(Waiting)
	}
	defer l.mu.Unlock()
	l.total++
	l.pending++
	l.waiting[source]++
	return &place{l: l, source: source}, nil
}

func (l *limiter) stats() Stats {
	l.mu.Lock()
	defer l.mu.Unlock()
	seen := len(l.sources)
	for s := range l.waiting {
		if l.sources[s] == 0 {
			seen++
		}
	}
	return Stats{Total: l.total, Waiting: l.pending, Sources: seen, Users: len(l.users)}
}

// place is what one connection holds of the limits, from its start to its
// end. l.mu guards it.
type place struct {
	l      *limiter
	source string
	user   string // once signed in
	device string
	left   bool
}

// full reports whether user may not have another connection, of device.
func (l *limiter) full(user, device string) bool {
	devices, n := l.users[user], 0
	for _, of := range devices {
		n += of
	}
	return devices[device] == 0 && over(len(devices), l.limits.PerUser) || over(n, 2*l.limits.PerUser)
}

// admit moves the connection from those that sign in to those of user. A
// refused one keeps its place until it closes.
func (p *place) admit(user, device string) error {
	l := p.l
	l.mu.Lock()
	switch {
	case p.left:
		l.mu.Unlock()
		return errClosed
	case p.user != "":
		l.mu.Unlock()
		return nil
	case l.full(user, device):
		l.mu.Unlock()
		return l.refuse(User)
	case over(l.sources[p.source], l.limits.PerSource):
		l.mu.Unlock()
		return l.refuse(Source)
	}
	defer l.mu.Unlock()
	p.user, p.device = user, device
	l.pending--
	less(l.waiting, p.source)
	l.sources[p.source]++
	if l.users[user] == nil {
		l.users[user] = map[string]int{}
	}
	l.users[user][device]++
	return nil
}

// leave gives the place back. Only the first call does.
func (p *place) leave() {
	l := p.l
	l.mu.Lock()
	defer l.mu.Unlock()
	if p.left {
		return
	}
	p.left = true
	l.total--
	if p.user == "" {
		l.pending--
		less(l.waiting, p.source)
		return
	}
	less(l.sources, p.source)
	if less(l.users[p.user], p.device); len(l.users[p.user]) == 0 {
		delete(l.users, p.user)
	}
}
