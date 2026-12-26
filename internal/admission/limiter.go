// Package admission bounds how many connections pier holds: in all, from
// each source while they sign in and once they have, and of each user. A
// [Front] opens the client listeners, counts every connection there, and
// gives its place back when the connection closes, however it ends.
package admission

import (
	"container/list"
	"net/http"
	"sync"
	"time"
)

// Limits are the most connections of each kind. Zero is no limit.
type Limits struct {
	// Total bounds the connections of this node, signed in or not.
	Total int
	// Waiting bounds those that have not signed in. A new one beyond it
	// takes the place of the one that waits longest, so that nobody keeps
	// others out by waiting, and what is left of Total is for those who
	// have signed in.
	Waiting int
	// WaitingPerSource bounds those of one source that have not signed in,
	// and WaitingPerNetwork those of one IPv6 /56. There, too, a new one
	// takes the place of the one that waits longest, so that one client
	// keeps out nobody else behind its address.
	WaitingPerSource, WaitingPerNetwork int
	// PerSource bounds those of one source that have, and PerNetwork those
	// of one IPv6 /56.
	PerSource, PerNetwork int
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
	WaitedLongest Reason = "waited_longest"
	Source        Reason = "source"
	User          Reason = "user"
	UnknownSource Reason = "unknown_source"
)

// text is what the client is told.
func (r Reason) text() string {
	switch r {
	case WaitedLongest:
		return "too many connections are signing in, and this one waited longest"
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
	case Total, WaitedLongest:
		return http.StatusServiceUnavailable
	case UnknownSource:
		return http.StatusForbidden
	}
	return http.StatusTooManyRequests
}

// Stats are the connections that hold a place, for tests and /status.
type Stats struct {
	// Total are all of them, Waiting those that have not signed in.
	Total   int `json:"total"`
	Waiting int `json:"waiting"`
	// Sources and Users are how many different ones there are. A network
	// counts beside its sources.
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
	waiting map[string]int            // by source, and by network
	sources map[string]int            // by source, and by network
	queue   *list.List                // the places that wait, the longest first
	users   map[string]map[string]int // by app and user, then by device

	told   time.Time      // when refusals were last logged
	untold map[Reason]int // refusals since
}

// newLimiter returns a limiter that calls refused for every refusal, and at
// most once a minute with how many there were of each reason since the last.
func newLimiter(l Limits, refused func(Reason, map[Reason]int)) *limiter {
	return &limiter{limits: l, refused: refused, now: time.Now, untold: map[Reason]int{},
		queue: list.New(), waiting: map[string]int{}, sources: map[string]int{}, users: map[string]map[string]int{}}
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

// enter gives a new connection a place among those that sign in. ended is
// called, on a goroutine of its own, should another take the place.
func (l *limiter) enter(from source, ended func(*Error)) (*place, *Error) {
	l.mu.Lock()
	var out *place
	switch {
	case over(l.waiting[from.address], l.limits.WaitingPerSource):
		out = l.oldest(func(p *place) bool { return p.from.address == from.address })
	case from.over(l.waiting, 0, l.limits.WaitingPerNetwork):
		out = l.oldest(func(p *place) bool { return p.from.network == from.network })
	case over(l.queue.Len(), l.limits.Waiting) || over(l.total, l.limits.Total):
		if out = l.oldest(anyone); out == nil {
			l.mu.Unlock()
			return nil, l.refuse(Total)
		}
	}
	p := &place{l: l, from: from, ended: ended}
	p.at = l.queue.PushBack(p)
	l.total++
	from.add(l.waiting, 1)
	l.mu.Unlock()
	l.end(out)
	return p, nil
}

// signedIn gives a connection a place that came with who it is of. It does
// not wait, and takes a place of those that do when there is no other.
func (l *limiter) signedIn(from source, user, device string) (*place, *Error) {
	l.mu.Lock()
	if r := l.refuses(from, user, device); r != "" {
		l.mu.Unlock()
		return nil, l.refuse(r)
	}
	var out *place
	if over(l.total, l.limits.Total) {
		if out = l.oldest(anyone); out == nil {
			l.mu.Unlock()
			return nil, l.refuse(Total)
		}
	}
	p := &place{l: l, from: from}
	l.total++
	l.settle(p, user, device)
	l.mu.Unlock()
	l.end(out)
	return p, nil
}

func anyone(*place) bool { return true }

// oldest takes its place from the connection that waits longest of those that
// of picks, and returns it, or nil when none waits. l.mu is held.
func (l *limiter) oldest(of func(*place) bool) *place {
	for at := l.queue.Front(); at != nil; at = at.Next() {
		if p, _ := at.Value.(*place); of(p) {
			l.gone(p)
			return p
		}
	}
	return nil
}

// end tells the connection of a place that it was taken.
func (l *limiter) end(p *place) {
	if p == nil {
		return
	}
	refusal := l.refuse(WaitedLongest)
	if p.ended != nil {
		go p.ended(refusal)
	}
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
	return Stats{Total: l.total, Waiting: l.queue.Len(), Sources: seen, Users: len(l.users)}
}

// place is what one connection holds of the limits, from its start to its
// end. l.mu guards it.
type place struct {
	l      *limiter
	from   source
	ended  func(*Error)
	at     *list.Element // in the queue, while it waits
	user   string        // once signed in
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

// refuses returns the limit that keeps user from another connection of
// device and from, or "". l.mu is held.
func (l *limiter) refuses(from source, user, device string) Reason {
	switch {
	case l.full(user, device):
		return User
	case from.over(l.sources, l.limits.PerSource, l.limits.PerNetwork):
		return Source
	}
	return ""
}

// settle counts p among the connections of user. l.mu is held.
func (l *limiter) settle(p *place, user, device string) {
	p.user, p.device = user, device
	p.from.add(l.sources, 1)
	if l.users[user] == nil {
		l.users[user] = map[string]int{}
	}
	l.users[user][device]++
}

// admit moves the connection from those that sign in to those of user. A
// refused one keeps its place until it closes. One that lost its place while
// its credentials were checked is told so, and not that they are no good.
func (p *place) admit(user, device string) error {
	l := p.l
	l.mu.Lock()
	switch {
	case p.left:
		l.mu.Unlock()
		return &Error{Reason: WaitedLongest}
	case p.user != "":
		l.mu.Unlock()
		return nil
	}
	if r := l.refuses(p.from, user, device); r != "" {
		l.mu.Unlock()
		return l.refuse(r)
	}
	defer l.mu.Unlock()
	l.queue.Remove(p.at)
	p.from.add(l.waiting, -1)
	l.settle(p, user, device)
	return nil
}

// leave gives the place back. Only the first call does.
func (p *place) leave() {
	l := p.l
	l.mu.Lock()
	defer l.mu.Unlock()
	if !p.left {
		l.gone(p)
	}
}

// gone takes p out of the counts. l.mu is held.
func (l *limiter) gone(p *place) {
	p.left = true
	l.total--
	if p.user == "" {
		l.queue.Remove(p.at)
		p.from.add(l.waiting, -1)
		return
	}
	p.from.add(l.sources, -1)
	if less(l.users[p.user], p.device); len(l.users[p.user]) == 0 {
		delete(l.users, p.user)
	}
}
