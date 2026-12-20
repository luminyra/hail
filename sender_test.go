package hail

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/resil"
	"github.com/luminyra/trans/client"
)

// local reaches the test servers on the loopback address, which the
// default client refuses, and follows no redirect.
var local = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func TestSenderRefusesInternalAddressesByDefault(t *testing.T) {
	var called atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called.Store(true) }))
	defer server.Close()
	for _, url := range []string{server.URL, "http://169.254.169.254/latest/meta-data", "http://[::1]:1/"} {
		err := (&Sender{}).Send(t.Context(), Delivery{Endpoint: Endpoint{URL: url, Secrets: []Secret{NewSecret()}}})
		if !errors.Is(err, client.ErrBlocked) {
			t.Fatalf("%s: %v", url, err)
		}
	}
	if called.Load() {
		t.Fatal("reached the loopback server")
	}
	if defaultClient.CheckRedirect(nil, nil) != http.ErrUseLastResponse {
		t.Fatal("the default client follows redirects")
	}
}

func TestSenderPostsSigned(t *testing.T) {
	secret, now := NewSecret(), time.Unix(1700000000, 0)
	var got *http.Request
	var body []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		v := Verifier{Secrets: []Secret{secret}, Now: func() time.Time { return now }}
		var err error
		if body, err = v.VerifyRequest(r); err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		}
		got = r
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	s := &Sender{Now: func() time.Time { return now }, Client: local}
	err := s.Send(t.Context(), Delivery{
		Event: Event{ID: "msg_1", Payload: []byte(`{"type":"x"}`)},
		Endpoint: Endpoint{URL: server.URL + "/hooks?token=t", Secrets: []Secret{secret},
			Header: http.Header{"authorization": {"Bearer b"}, HeaderID: {"forged"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.Method != http.MethodPost || got.URL.Path != "/hooks" || got.Header.Get("Content-Type") != "application/json" ||
		got.Header.Get("User-Agent") != "hail" || got.Header.Get("Authorization") != "Bearer b" ||
		got.Header.Get(HeaderID) != "msg_1" || got.Header.Get(HeaderTimestamp) != "1700000000" || string(body) != `{"type":"x"}` {
		t.Fatalf("%v %s", got.Header, body)
	}
}

func TestSenderClassifiesAnswers(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	cases := []struct {
		status     int
		retryAfter string
		wait       time.Duration
		gone       bool
		throttled  bool
	}{
		{status: http.StatusInternalServerError},
		{status: http.StatusNotFound},
		{status: http.StatusFound},
		{status: http.StatusGone, gone: true},
		{status: http.StatusTooManyRequests, retryAfter: "120", wait: 2 * time.Minute, throttled: true},
		{status: http.StatusServiceUnavailable, retryAfter: now.Add(time.Hour).Format(http.TimeFormat), wait: time.Hour, throttled: true},
		{status: http.StatusBadGateway, retryAfter: "soon", throttled: true},
		{status: http.StatusGatewayTimeout, retryAfter: "-5", throttled: true},
		{status: http.StatusBadRequest, retryAfter: "99999999999", wait: maxRetryAfter, throttled: true},
		{status: http.StatusBadRequest, retryAfter: now.Add(-time.Hour).Format(http.TimeFormat), throttled: true},
		{status: http.StatusBadRequest, retryAfter: "0", throttled: true},
		{status: http.StatusBadRequest, retryAfter: "+5"},
		{status: http.StatusBadRequest, retryAfter: " 30 ", wait: 30 * time.Second, throttled: true},
	}
	for _, tc := range cases {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if tc.retryAfter != "" {
				w.Header().Set("Retry-After", tc.retryAfter)
			}
			if tc.status == http.StatusFound {
				w.Header().Set("Location", "/elsewhere")
			}
			w.WriteHeader(tc.status)
			_, _ = w.Write([]byte(strings.Repeat("a", 100)))
		}))
		s := &Sender{Now: func() time.Time { return now }, MaxResponse: 10, Client: local}
		err := s.Send(t.Context(), Delivery{Event: Event{ID: "1"}, Endpoint: Endpoint{URL: server.URL, Secrets: []Secret{NewSecret()}}})
		server.Close()
		status, ok := errors.AsType[*StatusError](err)
		if !ok || status.Code != tc.status || status.RetryAfter != tc.wait || status.Gone() != tc.gone ||
			status.Throttled() != tc.throttled || len(status.Body) != 10 {
			t.Fatalf("%d: %#v", tc.status, err)
		}
		if strings.Contains(status.Error(), "aaa") || !strings.Contains(status.Error(), "answered") {
			t.Fatal(status.Error())
		}
	}
}

func TestSenderRefusesWhatItCannotSend(t *testing.T) {
	s := &Sender{}
	ctx := t.Context()
	secret := []Secret{NewSecret()}
	for _, tc := range []struct {
		secrets []Secret
		want    error
	}{
		{nil, ErrNoSecret},
		{[]Secret{{}}, ErrNoSecret},
		{[]Secret{NewSecret(), Secret("short")}, ErrSecretTooShort},
	} {
		err := s.Send(ctx, Delivery{Endpoint: Endpoint{URL: "https://example.test", Secrets: tc.secrets}})
		if !errors.Is(err, tc.want) || !resil.IsStop(err) {
			t.Fatalf("%v: %v", tc.secrets, err)
		}
	}
	for _, url := range []string{"", "ftp://example.test", "https://", "::bad", "http://example.test/\x7f"} {
		err := s.Send(ctx, Delivery{Endpoint: Endpoint{URL: url, Secrets: secret}})
		if !errors.Is(err, ErrEndpointURL) || !resil.IsStop(err) || strings.Contains(err.Error(), "example") {
			t.Fatalf("%q: %v", url, err)
		}
	}
}

func TestSenderKeepsTheURLOutOfErrors(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	url := server.URL + "/?token=secret"
	server.Close()
	err := (&Sender{Client: local}).Send(t.Context(), Delivery{Endpoint: Endpoint{URL: url, Secrets: []Secret{NewSecret()}}})
	if err == nil || strings.Contains(err.Error(), "token") {
		t.Fatal(err)
	}
}

func TestSenderTimesOut(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	defer server.Close()
	defer close(release)
	s := &Sender{Timeout: 20 * time.Millisecond, Client: &http.Client{}, UserAgent: "ward", ContentType: "text/plain"}
	err := s.Send(context.Background(), Delivery{Endpoint: Endpoint{URL: server.URL, Secrets: []Secret{NewSecret()}}})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}

func TestSenderAccept(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"errcode":310000,"errmsg":"sign not match"}`))
	}))
	defer srv.Close()
	refused := errors.New("refused")
	var seen string
	s := &Sender{Client: srv.Client(), Accept: func(resp *http.Response, body []byte) error {
		seen = string(body)
		if resp.StatusCode == http.StatusOK && strings.Contains(seen, `"errcode":310000`) {
			return refused
		}
		return nil
	}}
	d := Delivery{Endpoint: Endpoint{URL: srv.URL, Secrets: []Secret{NewSecret()}}, Event: Event{ID: "e1", Payload: []byte(`{}`)}}
	if err := s.Send(context.Background(), d); !errors.Is(err, refused) {
		t.Fatalf("Send = %v, want refused", err)
	}
	if seen == "" {
		t.Fatal("Accept saw no body")
	}
	s.Accept = func(*http.Response, []byte) error { return nil }
	if err := s.Send(context.Background(), d); err != nil {
		t.Fatalf("Send = %v", err)
	}
}
