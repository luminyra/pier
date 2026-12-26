package admission

import (
	"net/http"
	"net/netip"
	"slices"

	"github.com/luminyra/seal/pass"
)

// ParseProxies parses addresses and CIDR prefixes. bad is the index of the
// first that is neither, or -1.
func ParseProxies(list []string) (proxies []netip.Prefix, bad int) {
	for i, s := range list {
		p, err := netip.ParsePrefix(s)
		if err != nil {
			a, err := netip.ParseAddr(s)
			if err != nil || a.Zone() != "" {
				return nil, i
			}
			p = netip.PrefixFrom(a, a.BitLen())
		}
		proxies = append(proxies, p.Masked())
	}
	return proxies, -1
}

// source is what a client's address counts as: the address of IPv4, and the
// /64 of IPv6, all of which one client commonly has. A home or an office has
// up to a /56 of them, the network; IPv4 has none.
type source struct{ address, network string }

func sourceOf(a netip.Addr) source {
	a = a.Unmap().WithZone("")
	if a.Is6() {
		p, _ := a.Prefix(64)
		n, _ := a.Prefix(56)
		return source{p.String(), n.String()}
	}
	return source{address: a.String()}
}

// over reports whether s has as many in counts as either limit allows.
func (s source) over(counts map[string]int, address, network int) bool {
	return over(counts[s.address], address) || s.network != "" && over(counts[s.network], network)
}

// add counts n more of s.
func (s source) add(counts map[string]int, n int) {
	for _, key := range []string{s.address, s.network} {
		if key == "" {
			continue
		}
		if counts[key] += n; counts[key] <= 0 {
			delete(counts, key)
		}
	}
}

// sourceIn returns where a request comes from. That is its peer, or behind one
// of the proxies what the proxy says in the one Identity-Client-Ip header it
// writes. No other header counts, and none of a peer that is no proxy. It
// reports false when the source cannot be told.
func sourceIn(r *http.Request, proxies []netip.Prefix) (source, bool) {
	peer, err := netip.ParseAddrPort(r.RemoteAddr)
	if err != nil {
		return source{}, false
	}
	ip := peer.Addr().Unmap()
	if !slices.ContainsFunc(proxies, func(p netip.Prefix) bool { return p.Contains(ip) }) {
		return sourceOf(ip), true
	}
	said := r.Header.Values(pass.HeaderClientIP)
	if len(said) != 1 {
		return source{}, false
	}
	client, err := netip.ParseAddr(said[0])
	if err != nil || client.Unmap().IsUnspecified() {
		return source{}, false
	}
	return sourceOf(client), true
}
