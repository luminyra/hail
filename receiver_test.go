package hail

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/luminyra/resil"
)

// signedRequest returns a POST of body signed by secrets.
func signedRequest(body string, secrets ...Secret) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/hooks", strings.NewReader(body))
	SetHeaders(r.Header, "msg_1", time.Now(), []byte(body), secrets...)
	return r
}

func TestReceiver(t *testing.T) {
	old, current := NewSecret(), NewSecret()
	unread := signedRequest("ok", current)
	unread.Body = io.NopCloser(iotest.ErrReader(errors.New("cut")))
	get := httptest.NewRequest(http.MethodGet, "/hooks", nil)
	stale := signedRequest("ok")
	SetHeaders(stale.Header, "msg_1", time.Now().Add(-time.Hour), []byte("ok"), current)
	for _, tc := range []struct {
		name    string
		req     *http.Request
		code    int
		handled bool
		log     string
	}{
		{"accepted", signedRequest("ok", current), 204, true, ""},
		{"old secret", signedRequest("ok", old), 204, true, ""},
		{"at the limit", signedRequest(strings.Repeat("x", 16), current), 204, true, ""},
		{"failed", signedRequest("down", current), 500, true, `level=ERROR msg="webhook failed" id=msg_1 error="db down"`},
		{"dropped", signedRequest("malformed", current), 204, true, `level=ERROR msg="webhook dropped" id=msg_1 error="read: malformed"`},
		{"forged", signedRequest("ok", NewSecret()), 401, false, `level=DEBUG msg="webhook refused" id=msg_1 error="hail: no matching webhook signature"`},
		{"unsigned", httptest.NewRequest(http.MethodPost, "/hooks", strings.NewReader("ok")), 401, false, "level=DEBUG"},
		{"stale", stale, 401, false, ErrTooOld.Error()},
		{"over the limit", signedRequest(strings.Repeat("x", 17), current), 413, false, ""},
		{"unreadable", unread, 400, false, ""},
		{"GET", get, 405, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logged strings.Builder
			handled := false
			rc := &Receiver{
				Verifier: Verifier{Secrets: []Secret{current, old}, MaxBody: 16},
				Handle: func(ctx context.Context, id string, body []byte) error {
					handled = true
					if id != "msg_1" || ctx != tc.req.Context() {
						t.Errorf("handled %q with another context or ID", id)
					}
					switch string(body) {
					case "down":
						return errors.New("db down")
					case "malformed":
						return fmt.Errorf("read: %w", resil.Stop(errors.New("malformed")))
					}
					return nil
				},
				Logger: slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug})),
			}
			w := httptest.NewRecorder()
			rc.ServeHTTP(w, tc.req)
			if w.Code != tc.code || handled != tc.handled {
				t.Errorf("answered %d, handled %v", w.Code, handled)
			}
			if !strings.Contains(logged.String(), tc.log) || tc.log == "" && logged.Len() > 0 {
				t.Errorf("logged %q", logged.String())
			}
			if allow := w.Header().Get("Allow"); (tc.code == 405) != (allow == "POST") {
				t.Errorf("Allow: %q", allow)
			}
		})
	}
}

func TestReceiverZeroValueRefuses(t *testing.T) {
	w := httptest.NewRecorder()
	(&Receiver{}).ServeHTTP(w, signedRequest("ok", Secret{}))
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("answered %d", w.Code)
	}
}

// One URL serves several apps: the secret of one must not pass a body that
// names another.
func TestReceiverSecretsFor(t *testing.T) {
	shared, shop, blog := NewSecret(), NewSecret(), NewSecret()
	apps := map[string][]Secret{"shop": {shop}, "blog": {blog}}
	perApp := func(body []byte) []Secret {
		var head struct {
			App string `json:"app"`
		}
		_ = json.Unmarshal(body, &head)
		return apps[head.App]
	}
	handle := func(context.Context, string, []byte) error { return nil }
	both := &Receiver{Verifier: Verifier{Secrets: []Secret{shared}}, SecretsFor: perApp, Handle: handle}
	only := &Receiver{SecretsFor: perApp, Handle: handle}
	for _, tc := range []struct {
		name   string
		rc     *Receiver
		body   string
		secret Secret
		code   int
	}{
		{"shared", both, `{"app":"shop"}`, shared, 204},
		{"shared, unknown app", both, `{"app":"new"}`, shared, 204},
		{"own", both, `{"app":"shop"}`, shop, 204},
		{"another app's", both, `{"app":"blog"}`, shop, 401},
		{"own without shared", only, `{"app":"blog"}`, blog, 204},
		{"unknown app without shared", only, `{"app":"new"}`, blog, 401},
		{"not JSON", only, `{`, blog, 401},
	} {
		w := httptest.NewRecorder()
		tc.rc.ServeHTTP(w, signedRequest(tc.body, tc.secret))
		if w.Code != tc.code {
			t.Errorf("%s: answered %d, want %d", tc.name, w.Code, tc.code)
		}
	}
}

// Over HTTP/1 the server closes the connection after a body too large
// rather than read the rest of it.
func TestReceiverClosesConnectionOfLargeBody(t *testing.T) {
	secret := NewSecret()
	server := httptest.NewServer(&Receiver{
		Verifier: Verifier{Secrets: []Secret{secret}},
		Handle:   func(context.Context, string, []byte) error { return nil },
	})
	defer server.Close()
	for size, want := range map[int]struct {
		code  int
		close bool
	}{
		DefaultMaxBody:     {http.StatusNoContent, false},
		DefaultMaxBody + 1: {http.StatusRequestEntityTooLarge, true},
	} {
		body := strings.Repeat("x", size)
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		SetHeaders(req.Header, "msg_1", time.Now(), []byte(body), secret)
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != want.code || resp.Close != want.close {
			t.Errorf("%d bytes: answered %d, close %v", size, resp.StatusCode, resp.Close)
		}
	}
}
