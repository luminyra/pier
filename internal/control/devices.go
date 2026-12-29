package control

import (
	"container/list"
	"context"
	"crypto/rand"
	"encoding/json"
	"strings"
	"sync"
	"time"

	"github.com/luminyra/moor"
	"github.com/nats-io/nats.go"
)

// Session IDs and signed attributes stay on the node. A random public
// reference identifies one specific incarnation of a device.
type Device struct {
	User       string `json:"user"`
	Device     string `json:"device"`
	Transport  string `json:"transport"`
	Platform   string `json:"platform"`
	Connection string `json:"connection"`
}

type Page struct {
	Total   int      `json:"total"`
	Devices []Device `json:"devices"`
}

type Target struct {
	Node       string `json:"node"`
	User       string `json:"user"`
	Device     string `json:"device"`
	Connection string `json:"connection"`
}

type active struct {
	public Device
	id     moor.Identity
	since  time.Time
}

type registry struct {
	mu          sync.RWMutex
	connections map[string]*list.Element
	order       list.List
	byDevice    map[[2]string]string
}

func (r *registry) observe(e moor.Event) {
	if e.Kind != moor.Connected && e.Kind != moor.Disconnected {
		return
	}
	k := [2]string{e.Identity.User, e.Identity.Device}
	r.mu.Lock()
	defer r.mu.Unlock()
	if previous, ok := r.byDevice[k]; ok {
		elem := r.connections[previous]
		old := elem.Value.(active)
		if old.since.After(e.Since) || e.Kind == moor.Disconnected && !old.since.Equal(e.Since) {
			return
		}
		r.order.Remove(elem)
		delete(r.connections, previous)
		delete(r.byDevice, k)
	}
	if e.Kind == moor.Connected {
		if r.connections == nil {
			r.connections = make(map[string]*list.Element)
			r.byDevice = make(map[[2]string]string)
		}
		ref := rand.Text()
		id := moor.Identity{User: e.Identity.User, Device: e.Identity.Device, Session: e.Identity.Session}
		d := Device{User: id.User, Device: id.Device, Platform: e.Identity.Platform, Transport: e.Transport, Connection: ref}
		if id.Device == id.Session {
			d.Device = "anonymous-" + ref
		}
		r.connections[ref] = r.order.PushBack(active{public: d, id: id, since: e.Since})
		r.byDevice[k] = ref
	}
}

func (r *registry) page(offset int) Page {
	r.mu.RLock()
	defer r.mu.RUnlock()
	total := r.order.Len()
	offset = min(total, max(0, offset))
	count := min(100, total-offset)
	page := Page{Total: total, Devices: make([]Device, 0, count)}
	if count == 0 {
		return page
	}
	// Walk from the nearer end in connection order. The response never
	// references the list or allocates storage for the rest of the node.
	elem := r.order.Front()
	if offset <= total/2 {
		for range offset {
			elem = elem.Next()
		}
	} else {
		elem = r.order.Back()
		for range total - 1 - offset {
			elem = elem.Prev()
		}
	}
	for range count {
		page.Devices = append(page.Devices, elem.Value.(active).public)
		elem = elem.Next()
	}
	return page
}

func (r *registry) kick(t Target, s *moor.Server) bool {
	r.mu.RLock()
	elem, ok := r.connections[t.Connection]
	var c active
	if ok {
		c = elem.Value.(active)
	}
	r.mu.RUnlock()
	return ok && c.public.User == t.User && c.public.Device == t.Device &&
		s.KickConnection(moor.ReasonKicked, "", c.id, c.since)
}

func (r *registry) drain(s *moor.Server, limit int) {
	r.mu.RLock()
	batch := make([]active, 0, min(limit, len(r.connections)))
	for e := r.order.Front(); e != nil && len(batch) < limit; e = e.Next() {
		batch = append(batch, e.Value.(active))
	}
	r.mu.RUnlock()
	for _, c := range batch {
		s.KickConnection(moor.ReasonReconnect, s.DrainHint, c.id, c.since)
	}
}

type request struct {
	Kick   *Target
	Offset int
}

type response struct {
	Page Page
	OK   bool
}

func subject(bucket, node string) string { return "pier.control." + bucket + "." + nodeKey(node) }

// Ask never stores device lists in JetStream. An unavailable node is not
// equivalent to a successful empty inventory or an accepted kick.
func Ask(ctx context.Context, nc *nats.Conn, bucket, node string, offset int, kick *Target) (Page, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	data, _ := json.Marshal(request{Kick: kick, Offset: offset})
	m, err := nc.RequestWithContext(ctx, subject(bucket, node), data)
	if err != nil {
		return Page{}, err
	}
	var reply response
	if err = json.Unmarshal(m.Data, &reply); err != nil {
		return Page{}, err
	}
	if !reply.OK {
		return Page{}, ErrConflict
	}
	return reply.Page, nil
}

func (g *Gateway) command(m *nats.Msg) {
	// Never allow a request to redirect a reply to a backend or KV subject.
	if !strings.HasPrefix(m.Reply, "_INBOX.") || len(m.Data) > 16<<10 {
		return
	}
	var req request
	if err := json.Unmarshal(m.Data, &req); err != nil {
		return
	}
	var reply response
	if req.Kick == nil {
		reply.Page = g.devices.page(req.Offset)
		reply.OK = true
	} else if req.Kick.Node == g.Node {
		reply.OK = g.devices.kick(*req.Kick, g.Server)
	}
	data, _ := json.Marshal(reply)
	_ = m.Respond(data)
}
