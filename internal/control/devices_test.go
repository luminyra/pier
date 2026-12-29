package control

import (
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/luminyra/moor"
)

func TestRegistryConnectionOrderAndBoundedPages(t *testing.T) {
	var r registry
	start := time.Now()
	event := func(i int) moor.Event {
		return moor.Event{Kind: moor.Connected, Since: start.Add(time.Duration(i)), Identity: moor.Identity{User: "app:user", Device: strconv.Itoa(i), Session: "private"}}
	}
	for i := range 250 {
		r.observe(event(i))
	}
	for offset, want := range map[int]int{-1: 100, 0: 100, 100: 100, 200: 50, 250: 0, math.MaxInt: 0} {
		page := r.page(offset)
		if page.Total != 250 || page.Devices == nil || len(page.Devices) != want || cap(page.Devices) > 100 {
			t.Fatalf("offset %d: total %d, len %d, cap %d", offset, page.Total, len(page.Devices), cap(page.Devices))
		}
		for j, d := range page.Devices {
			if d.Device != strconv.Itoa(max(offset, 0)+j) {
				t.Fatalf("offset %d: unexpected %v", offset, d)
			}
		}
	}
	before := r.page(110).Devices[0]
	old := event(110)
	next := old
	next.Since = old.Since.Add(time.Nanosecond)
	r.observe(next)
	r.observe(old)
	old.Kind = moor.Disconnected
	r.observe(old)
	after := r.page(249).Devices[0]
	if after.Device != before.Device || after.Connection == before.Connection || r.page(110).Devices[0].Device != "111" {
		t.Fatal("lost replacement or device order")
	}
	next.Kind = moor.Disconnected
	r.observe(next)
	if page := r.page(249); page.Total != 249 || len(page.Devices) != 0 {
		t.Fatal("stale connection")
	}
	anon := event(251)
	anon.Identity.Device = anon.Identity.Session
	r.observe(anon)
	if d := r.page(249).Devices[0]; d.Device != "anonymous-"+d.Connection {
		t.Fatal("anonymous device leaks session")
	}
	if r.kick(Target{User: before.User, Device: before.Device, Connection: before.Connection}, nil) {
		t.Fatal("stale kick")
	}
}
