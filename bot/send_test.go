package bot

import (
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luminyra/hail"
	"github.com/luminyra/resil"
)

type received struct {
	mu   sync.Mutex
	reqs []*http.Request
	body [][]byte
}

func (r *received) handler(w http.ResponseWriter, req *http.Request) {
	b, _ := io.ReadAll(req.Body)
	r.mu.Lock()
	r.reqs = append(r.reqs, req)
	r.body = append(r.body, b)
	r.mu.Unlock()
	switch {
	case strings.Contains(req.URL.Path, "fail"):
		w.WriteHeader(500)
	case strings.Contains(req.URL.Path, "refuse"):
		_, _ = w.Write([]byte(`{"errcode":93000,"errmsg":"invalid webhook url"}`))
	}
}

func (r *received) last() (*http.Request, []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reqs[len(r.reqs)-1], r.body[len(r.body)-1]
}

func TestEndpoint(t *testing.T) {
	secret := hail.NewSecret()
	ep, err := Endpoint("https://example.com/hook", Standard, secret.Encode())
	if err != nil || len(ep.Secrets) != 1 || string(ep.Secrets[0]) != string(secret) || ep.URL != "https://example.com/hook" {
		t.Errorf("standard %+v %v", ep, err)
	}
	if _, err := Endpoint("https://example.com/hook", Standard, "nope"); err == nil {
		t.Error("standard without a valid secret")
	}
	if ep, err := Endpoint("https://open.feishu.cn/x", Feishu, "SEC"); err != nil || string(ep.Secrets[0]) != "SEC" {
		t.Errorf("feishu %+v %v", ep, err)
	}
	if ep, err := Endpoint("https://oapi.dingtalk.com/x", DingTalk, ""); err != nil || len(ep.Secrets) != 0 {
		t.Errorf("dingtalk %+v %v", ep, err)
	}
	if _, err := Endpoint("https://qyapi.weixin.qq.com/x?key=K", WeCom, "S"); err == nil || strings.Contains(err.Error(), "K") {
		t.Errorf("wecom with secret: %v", err)
	}
	for _, u := range []string{"ftp://x/y", "https:///p?key=SECRET", "://bad"} {
		if _, err := Endpoint(u, Slack, ""); err == nil || strings.Contains(err.Error(), "SECRET") {
			t.Errorf("%s: %v", u, err)
		}
	}
	if _, err := Endpoint("https://x", "fax", ""); !errors.Is(err, ErrFormat) {
		t.Errorf("format %v", err)
	}
}

func TestEvent(t *testing.T) {
	e, err := Event("ops", WeCom, Alert{Type: "a.b", Title: "t"})
	if err != nil || e.Tenant != "ops" || e.Type != "a.b" || e.Headers[HeaderFormat] != "wecom" || !strings.Contains(string(e.Payload), `"msgtype":"markdown"`) {
		t.Errorf("%+v %v", e, err)
	}
	if _, err := Event("ops", "fax", Alert{}); !errors.Is(err, ErrFormat) {
		t.Error(err)
	}
}

func TestSend(t *testing.T) {
	var got received
	srv := httptest.NewServer(http.HandlerFunc(got.handler))
	defer srv.Close()
	now := time.UnixMilli(1765706400123)
	var asked int
	s := &Sender{Client: srv.Client(), UserAgent: "test", Now: func() time.Time { return now },
		Accept: func(*http.Response, []byte) error { asked++; return nil }}
	a := Alert{Type: "t", Title: "hello"}
	send := func(f Format, path, secret string) error {
		t.Helper()
		ep, err := Endpoint(srv.URL+path, f, secret)
		if err != nil {
			t.Fatal(err)
		}
		e, err := Event("x", f, a)
		if err != nil {
			t.Fatal(err)
		}
		e.ID = "id1"
		return s.Post(t.Context(), ep, e)
	}

	secret := hail.NewSecret()
	if err := send(Standard, "/std", secret.Encode()); err != nil {
		t.Fatal(err)
	}
	req, body := got.last()
	if err := (hail.Verifier{Secrets: []hail.Secret{secret}, Now: func() time.Time { return now }}).Verify(req.Header, body); err != nil {
		t.Errorf("standard signature: %v", err)
	}

	if err := send(DingTalk, "/ding?access_token=t", "S"); err != nil {
		t.Fatal(err)
	}
	req, _ = got.last()
	if q := req.URL.Query(); q.Get("sign") == "" || q.Get("timestamp") != "1765706400123" || q.Get("access_token") != "t" {
		t.Errorf("dingtalk query %v", q)
	}
	if req.Header.Get("User-Agent") != "test" {
		t.Errorf("user agent %q", req.Header.Get("User-Agent"))
	}

	if err := send(Feishu, "/fei", "S"); err != nil {
		t.Fatal(err)
	}
	_, body = got.last()
	var m map[string]any
	if err := json.Unmarshal(body, &m); err != nil || m["sign"] == nil || m["timestamp"] != "1765706400" || m["msg_type"] != "interactive" {
		t.Errorf("feishu body %s", body)
	}

	if err := send(Feishu, "/fei", ""); err != nil {
		t.Fatal(err)
	}
	if _, body = got.last(); strings.Contains(string(body), `"sign"`) {
		t.Errorf("unsigned feishu %s", body)
	}

	if err := send(WeCom, "/refuse", ""); err == nil || !strings.Contains(err.Error(), "93000") {
		t.Errorf("a WeCom refusal in a 200 passed: %v", err)
	}
	if err := send(Slack, "/refuse", ""); err != nil {
		t.Errorf("Slack answers are not read as bot codes: %v", err)
	}
	if err := send(Slack, "/fail", ""); err == nil {
		t.Error("a 500 passed")
	}
	if asked != 5 {
		t.Errorf("the sender's own Accept was asked %d times", asked)
	}

	// An event without the format header is sent as Standard.
	if err := s.Send(t.Context(), hail.Delivery{Event: hail.Event{ID: "x", Payload: []byte(`{}`)},
		Endpoint: hail.Endpoint{URL: srv.URL + "/plain", Secrets: []hail.Secret{secret}}}); err != nil {
		t.Error(err)
	}
	// An unknown format, or a payload Feishu cannot be signed in, is given
	// up at once.
	for _, e := range []hail.Event{
		{Payload: []byte(`{}`), Headers: map[string]string{HeaderFormat: "fax"}},
		{Payload: []byte(`[`), Headers: map[string]string{HeaderFormat: "feishu"}},
	} {
		err := s.Post(t.Context(), hail.Endpoint{URL: srv.URL, Secrets: []hail.Secret{hail.Secret("S")}}, e)
		if !resil.IsStop(err) {
			t.Errorf("%s: %v", e.Headers[HeaderFormat], err)
		}
	}
	if err := s.Post(t.Context(), hail.Endpoint{URL: "http://[::1", Secrets: []hail.Secret{hail.Secret("S")}},
		hail.Event{Payload: []byte(`{}`), Headers: map[string]string{HeaderFormat: "dingtalk"}}); err == nil || resil.IsStop(err) {
		t.Errorf("a bad DingTalk URL, which the resolver may fix, is not retried: %v", err)
	}
	// The zero value posts too, with the default client and clock.
	var zero Sender
	if err := zero.Post(t.Context(), hail.Endpoint{URL: srv.URL}, hail.Event{Payload: []byte(`{}`), Headers: map[string]string{HeaderFormat: "slack"}}); err == nil {
		t.Error("the default client reached a loopback address")
	}
}
