package app

import (
	"crypto/tls"
	"slices"
	"testing"
)

func TestHTTP1Only(t *testing.T) {
	inner := &tls.Config{NextProtos: []string{"h2", "http/1.1"}}
	cfg := http1Only(&tls.Config{NextProtos: []string{"h2"}, GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) { return inner, nil }})
	got, err := cfg.GetConfigForClient(&tls.ClientHelloInfo{})
	if err != nil || !slices.Equal(got.NextProtos, []string{"http/1.1"}) || !slices.Equal(cfg.NextProtos, []string{"http/1.1"}) {
		t.Fatal(got.NextProtos, err)
	}
	if !slices.Equal(inner.NextProtos, []string{"h2", "http/1.1"}) {
		t.Fatal("the inner configuration changed")
	}
	if plain := http1Only(&tls.Config{}); plain.GetConfigForClient != nil {
		t.Fatal("a callback appeared")
	}
}
