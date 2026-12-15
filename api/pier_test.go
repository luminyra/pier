package pier_test

import (
	"errors"
	"testing"

	pier "github.com/luminyra/pier/api"
)

func TestCommand(t *testing.T) {
	c := pier.Command(1, 0x8001)
	if c != 0x0001_8001 || pier.Service(c) != 1 || pier.Method(c) != 0x8001 {
		t.Fatalf("command %#x: service %d, method %#x", c, pier.Service(c), pier.Method(c))
	}
	if pier.Service(pier.CommandSetBackground) != 0 {
		t.Fatal("SetBackground is not pier's own")
	}
}

func TestUserKey(t *testing.T) {
	key := pier.UserKey("app", "u:1")
	if key != "app:u:1" {
		t.Fatal(key)
	}
	app, user, ok := pier.SplitUserKey(key)
	if !ok || app != "app" || user != "u:1" {
		t.Fatal(app, user, ok)
	}
	if _, _, ok := pier.SplitUserKey("bare"); ok {
		t.Fatal("a bare user is a key")
	}
}

func TestRequest(t *testing.T) {
	in := pier.Request{Command: pier.Command(2, 7), ID: "r1", Node: "pier-0", Transport: "ws"}
	headers := map[string]string{"Other": "x"}
	in.Write(headers)
	if headers[pier.HeaderCommand] != "131079" || headers[pier.HeaderMethod] != "7" || headers["Other"] != "x" {
		t.Fatal(headers)
	}
	out, err := pier.ReadRequest(headers)
	if err != nil || out != in || out.Service() != 2 || out.Method() != 7 {
		t.Fatal(out, err)
	}

	sparse := map[string]string{}
	pier.Request{Command: 5}.Write(sparse)
	if len(sparse) != 2 {
		t.Fatal(sparse)
	}
	if r, err := pier.ReadRequest(map[string]string{pier.HeaderCommand: "5"}); err != nil || r.Command != 5 {
		t.Fatal(r, err)
	}
	for name, h := range map[string]map[string]string{
		"none":       {},
		"not number": {pier.HeaderCommand: "x"},
		"too large":  {pier.HeaderCommand: "4294967296"},
		"mismatch":   {pier.HeaderCommand: "65537", pier.HeaderMethod: "2"},
	} {
		if _, err := pier.ReadRequest(h); !errors.Is(err, pier.ErrNoCommand) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestError(t *testing.T) {
	e := &pier.Error{Code: pier.CodeTimeout}
	if string(e.Payload()) != `{"code":"PIER_TIMEOUT"}` || e.Error() != "PIER_TIMEOUT" {
		t.Fatal(string(e.Payload()), e.Error())
	}
	got, err := pier.ParseError([]byte(`{"code":"NOT_FOUND","message":"No such chat."}`))
	if err != nil || got.Code != "NOT_FOUND" || got.Error() != "NOT_FOUND: No such chat." {
		t.Fatal(got, err)
	}
	if _, err := pier.ParseError([]byte(`{}`)); err == nil {
		t.Fatal("no code")
	}
	if _, err := pier.ParseError([]byte(`x`)); err == nil {
		t.Fatal("not JSON")
	}
}
