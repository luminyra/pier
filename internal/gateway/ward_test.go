package gateway

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/hail"
	"github.com/luminyra/moor"
	pier "github.com/luminyra/pier/api"
	"github.com/luminyra/pier/internal/config"
	"github.com/luminyra/ward/event"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestKicks(t *testing.T) {
	kicked := &kicks{}
	k := NewKicks(kicked, []string{app, other}, nil, quiet)
	events := k.Events()
	ctx := context.Background()
	session := func(app, user, sid string, reason event.Reason) error {
		return events.SessionEnded(ctx, event.Message[event.SessionData]{Type: event.SessionEnded,
			Data: event.SessionData{AppID: app, UserID: user, SessionID: sid, Reason: reason}})
	}
	user := func(t event.Type, app, user string, disabled bool) error {
		return events.User(ctx, event.Message[event.UserData]{Type: t,
			Data: event.UserData{AppID: app, User: event.User{UserID: user, Disabled: disabled}}})
	}
	machine := func(t event.Type, app, id string, disabled bool) error {
		return events.Machine(ctx, event.Message[event.MachineData]{Type: t,
			Data: event.MachineData{AppID: app, UserID: id, Machine: event.Machine{MachineID: id, Disabled: disabled}}})
	}
	for i, err := range []error{
		machine(event.MachineDeleted, app, "machine_1", false),
		machine(event.MachineUpdated, app, "machine_2", true),
		machine(event.MachineUpdated, app, "machine_3", false),
		machine(event.MachineCreated, app, "machine_4", false),
		machine(event.MachineDeleted, "app-9", "machine_5", false),
		machine(event.MachineDeleted, app, "", false),
		session(app, "u1", "s1", event.ReasonLogout),
		user(event.UserDeleted, app, "u2", false),
		user(event.UserDeleted, other, "u2", false),
		user(event.UserUpdated, app, "u3", true),
		user(event.UserUpdated, app, "u4", false),
		session("app-9", "u5", "s5", event.ReasonRevoked),
		session(app, "u6", "", event.ReasonRevoked),
		user(event.UserCreated, app, "u7", false),
		user(event.UserDeleted, "app-9", "u8", false),
	} {
		if err != nil {
			t.Fatalf("event %d: %v", i, err)
		}
	}
	got := map[string]kick{}
	for _, k := range kicked.all() {
		got[k.target.User] = k
	}
	// Each app's event closes only that app's connections of the user.
	want := map[string]kick{
		"app-1:u1":        {moor.Reason(pier.ReasonSessionEnded), "session ended: logout", moor.Target{User: "app-1:u1", Session: "s1"}},
		"app-1:u2":        {moor.Reason(pier.ReasonUserDeleted), "user deleted", moor.Target{User: "app-1:u2"}},
		"app-2:u2":        {moor.Reason(pier.ReasonUserDeleted), "user deleted", moor.Target{User: "app-2:u2"}},
		"app-1:machine_1": {moor.Reason(pier.ReasonUserDeleted), "machine deleted", moor.Target{User: "app-1:machine_1"}},
		"app-1:machine_2": {moor.Reason(pier.ReasonUserDisabled), "machine disabled", moor.Target{User: "app-1:machine_2"}},
		"app-1:u3":        {moor.Reason(pier.ReasonUserDisabled), "user disabled", moor.Target{User: "app-1:u3"}},
	}
	if len(got) != len(want) {
		t.Fatalf("kicks %+v", got)
	}
	for user, k := range want {
		g := got[user]
		if g.reason != k.reason || g.text != k.text || g.target.User != k.target.User || g.target.Session != k.target.Session {
			t.Errorf("%s: %+v, want %+v", user, g, k)
		}
		if g.reason.Reconnect() {
			t.Errorf("%s: reason %d asks to reconnect", user, g.reason)
		}
	}
	kicked.err = errors.New("locator down")
	if err := user(event.UserDeleted, app, "u2", false); err == nil {
		t.Fatal("a failed kick is acknowledged")
	}
}

func TestWebhooks(t *testing.T) {
	kicked := &kicks{}
	reader := sdkmetric.NewManualReader()
	metrics := NewMetrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)), quiet, nil)
	w := NewWebhooks(NewKicks(kicked, []string{app, other}, metrics, quiet), quiet)
	server := httptest.NewServer(w)
	t.Cleanup(server.Close)
	shared, mine := hail.NewSecret(), hail.NewSecret()
	post := func(body string, secret hail.Secret) int {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		hail.SetHeaders(req.Header, "msg_1", time.Now(), []byte(body), secret)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if err := resp.Body.Close(); err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode
	}
	ended := `{"type":"session.ended","data":{"appId":"app-1","userId":"u1","sessionId":"s1","reason":"logout"}}`

	// Without secrets there is no webhook.
	if status := post(ended, shared); status != http.StatusNotFound {
		t.Fatalf("without secrets: %d", status)
	}
	if err := w.Apply(config.Webhook{Secrets: []string{shared.Encode()}, AppSecrets: map[string][]string{app: {mine.Encode()}}}); err != nil {
		t.Fatal(err)
	}
	if status := post(ended, shared); status != http.StatusNoContent {
		t.Fatalf("shared secret: %d", status)
	}
	if status := post(ended, mine); status != http.StatusNoContent {
		t.Fatalf("app secret: %d", status)
	}
	// The secret of one app passes no event of another.
	if status := post(strings.Replace(ended, app, other, 1), mine); status != http.StatusUnauthorized {
		t.Fatalf("other app: %d", status)
	}
	if n := len(kicked.all()); n != 2 {
		t.Fatalf("%d kicks", n)
	}
	kicked.err = errors.New("locator down")
	if status := post(ended, shared); status != http.StatusInternalServerError {
		t.Fatalf("failed kick: %d", status)
	}
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	counted := false
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			counted = counted || m.Name == "pier.webhooks"
		}
	}
	if !counted {
		t.Fatal("no webhook metric")
	}
	if err := w.Apply(config.Webhook{Secrets: []string{"whsec_not base64!"}}); err == nil {
		t.Fatal("bad secret applied")
	}
	if err := w.Apply(config.Webhook{}); err != nil {
		t.Fatal(err)
	}
	if status := post(ended, shared); status != http.StatusNotFound {
		t.Fatalf("secrets removed: %d", status)
	}
}
