package gateway

import (
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	pier "github.com/luminyra/pier/api"
)

func TestBearer(t *testing.T) {
	for in, want := range map[string]string{"Bearer abc": "abc", "bearer abc": "abc", "BEARER abc": "abc"} {
		if got, ok := bearer(in); !ok || got != want {
			t.Errorf("%q: %q %v", in, got, ok)
		}
	}
	for _, in := range []string{"", "Bearer", "Basic abc", "Bearerabc"} {
		if _, ok := bearer(in); ok {
			t.Errorf("%q accepted", in)
		}
	}
}

func TestCodeLabel(t *testing.T) {
	m := NewMetrics(nil, slog.New(slog.DiscardHandler), nil)
	for i := range maxCodes {
		if code := fmt.Sprint("APP_", i); m.codeLabel(code) != code {
			t.Fatalf("code %d relabelled", i)
		}
	}
	if got := m.codeLabel("APP_0"); got != "APP_0" {
		t.Fatalf("a seen code: %q", got)
	}
	if got := m.codeLabel("APP_NEW"); got != codeOther {
		t.Fatalf("beyond the bound: %q", got)
	}
	if got := m.codeLabel(pier.CodeTimeout); got != pier.CodeTimeout {
		t.Fatalf("pier's code: %q", got)
	}
	if got := m.codeLabel(codeOK); got != codeOK {
		t.Fatalf("OK: %q", got)
	}
	m = NewMetrics(nil, nil, nil)
	if got := m.codeLabel(string(make([]byte, maxCodeLen+1))); got != codeOther {
		t.Fatalf("a long code: %q", got)
	}
}

func TestStatusRecorderUnwrap(t *testing.T) {
	rw := httptest.NewRecorder()
	var w http.ResponseWriter = &statusRecorder{ResponseWriter: rw}
	if u, ok := w.(interface{ Unwrap() http.ResponseWriter }); !ok || u.Unwrap() != rw {
		t.Fatal("no Unwrap")
	}
	if err := http.NewResponseController(w).Flush(); err != nil {
		t.Fatal(err)
	}
}
