// Package control owns the shared routing policy and gateway supervision.
// Only the fields in Policy ever cross the control boundary. Listener keys,
// Ward credentials and other local settings stay on their gateway.
package control

import (
	"errors"
	"math"
	"time"

	"github.com/luminyra/pier/internal/config"
)

var (
	ErrInvalid  = errors.New("invalid policy or command")
	ErrConflict = errors.New("stale revision, node or connection")
)

type Service struct {
	ID        int    `json:"id"`
	Name      string `json:"name"`
	Subject   string `json:"subject"`
	TimeoutMS int64  `json:"timeout_ms"`
}

type Policy struct {
	Services []Service     `json:"services"`
	Limits   config.Limits `json:"limits"`
}

type Release struct {
	Policy
	Revision uint64    `json:"revision"`
	At       time.Time `json:"at"`
	Actor    string    `json:"actor"`
}

func initial(cfg *config.Config) (Policy, error) {
	p := Policy{Services: make([]Service, 0, len(cfg.Services)), Limits: cfg.Limits}
	for _, s := range cfg.Services {
		if s.Timeout%time.Millisecond != 0 {
			return Policy{}, ErrInvalid
		}
		p.Services = append(p.Services, Service{s.ID, s.Name, s.Subject, s.Timeout.Milliseconds()})
	}
	return p, nil
}

// Merge returns a fresh configuration. The caller only installs it after
// every participant has prepared successfully.
func (p Policy) Merge(local *config.Config) (*config.Config, error) {
	if p.Services == nil || p.Limits.Burst < 0 || p.Limits.MaxSessions < 1 {
		return nil, ErrInvalid
	}
	c := *local
	c.Services = make([]config.Service, len(p.Services))
	c.Limits = p.Limits
	for i, s := range p.Services {
		if s.TimeoutMS < 0 || s.TimeoutMS > math.MaxInt64/int64(time.Millisecond) {
			return nil, ErrInvalid
		}
		c.Services[i] = config.Service{ID: s.ID, Name: s.Name, Subject: s.Subject, Timeout: time.Duration(s.TimeoutMS) * time.Millisecond}
	}
	if err := c.ValidatePolicy(); err != nil {
		return nil, ErrInvalid
	}
	return &c, nil
}
