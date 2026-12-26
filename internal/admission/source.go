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

// sourceOf is what a client's address counts as: the address of IPv4, and
// the /64 of IPv6, all of which one client commonly has.
func sourceOf(a netip.Addr) string {
	a = a.Unmap().WithZone("")
	if a.Is6() {
		p, _ := a.Prefix(64)
		return p.String()
	}
	return a.String()
}

// source returns where a request comes from. That is its peer, or behind one
// of the proxies what the proxy says in the one Identity-Client-Ip header it
// writes. No other header counts, and none of a peer that is no proxy. It
// reports false when the source cannot be told.
func source(r *http.Request, proxies []netip.Prefix) (string, bool) {
	peer, err := netip.ParseAddrPort(r.RemoteAddr)
	if err != nil {
		return "", false
	}
	ip := peer.Addr().Unmap()
	if !slices.ContainsFunc(proxies, func(p netip.Prefix) bool { return p.Contains(ip) }) {
		return sourceOf(ip), true
	}
	said := r.Header.Values(pass.HeaderClientIP)
	if len(said) != 1 {
		return "", false
	}
	client, err := netip.ParseAddr(said[0])
	if err != nil || client.IsUnspecified() {
		return "", false
	}
	return sourceOf(client), true
}
