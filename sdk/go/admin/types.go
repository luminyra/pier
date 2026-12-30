package admin

import "time"

// Status describes a single node or, when Control is true, the online cluster.
type Status struct {
	IdentitySigning bool      `json:"identity_signing"`
	Node            string    `json:"node"`
	Version         string    `json:"version"`
	Connections     int       `json:"connections"`
	Pending         int       `json:"pending"`
	Admission       Admission `json:"admission"`
	Services        []string  `json:"services"`
	Live            bool      `json:"live"`
	Ready           bool      `json:"ready"`
	NATSConnected   bool      `json:"nats_connected"`
	Control         bool      `json:"control"`
	CanWrite        bool      `json:"can_write"`
}

// Admission counts sessions and sources at the admission gate.
type Admission struct {
	Total   int `json:"total"`
	Waiting int `json:"waiting"`
	Sources int `json:"sources"`
	Users   int `json:"users"`
}

// Cluster lists nodes and retained releases, newest release first.
type Cluster struct {
	Nodes    []Node    `json:"nodes"`
	Releases []Release `json:"releases"`
}

// Node reports desired draining state and the last acknowledged state separately.
type Node struct {
	Node            string    `json:"node"`
	Version         string    `json:"version"`
	Revision        uint64    `json:"revision"`
	Draining        bool      `json:"draining"`
	AppliedDrain    bool      `json:"applied_drain"`
	Online          bool      `json:"online"`
	Ready           bool      `json:"ready"`
	Connections     int       `json:"connections"`
	Pending         int       `json:"pending"`
	Requests        uint64    `json:"requests"`
	SeenAt          time.Time `json:"seen_at"`
	Error           string    `json:"error"`
	Admission       Admission `json:"admission"`
	IdentitySigning bool      `json:"identity_signing"`
	// History is that of the release at Revision, zero from an older gateway.
	History time.Time `json:"history,omitzero"`
}

// Release is a policy snapshot with its optimistic concurrency revision.
type Release struct {
	Policy
	Revision uint64    `json:"revision"`
	At       time.Time `json:"at"`
	Actor    string    `json:"actor"`
	// History is when the bucket was made whose revisions Revision counts. A
	// bucket that was made anew counts from 1 again, in a later history.
	History time.Time `json:"history,omitzero"`
}

// Policy is a full replacement of routing and per-session limits.
type Policy struct {
	Services []Service `json:"services"`
	Limits   Limits    `json:"limits"`
}

// Service maps a protocol service ID to a NATS subject.
type Service struct {
	ID        int    `json:"id"`
	Name      string `json:"name"`
	Subject   string `json:"subject"`
	TimeoutMS int64  `json:"timeout_ms"`
}

// Limits controls request rate per session. A zero rate disables limiting.
type Limits struct {
	Rate        float64 `json:"rate"`
	Burst       int     `json:"burst"`
	MaxSessions int     `json:"max_sessions"`
}

// Event records a command attempt or its observed outcome.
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

// AuditPage is part of the audit log, newest first. Pass Next as before for the
// page after it, unless it is zero.
type AuditPage struct {
	Events []Event `json:"events"`
	Next   uint64  `json:"next"`
}

// Page contains one node's connected devices at the requested offset.
type Page struct {
	Total   int      `json:"total"`
	Devices []Device `json:"devices"`
}

// Device identifies one live connection. Reconnecting changes Connection.
type Device struct {
	User       string `json:"user"`
	Device     string `json:"device"`
	Transport  string `json:"transport"`
	Platform   string `json:"platform"`
	Connection string `json:"connection"`
}
