package hail

import (
	"encoding/base64"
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

	"github.com/luminyra/errs"
)

// The test vector of the Standard Webhooks reference libraries
// (libraries/go/webhook_test.go in github.com/standard-webhooks/standard-webhooks).
const (
	vectorSecret    = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"
	vectorID        = "msg_p5jXN8AQM9LWM0D4loKWxJek"
	vectorTimestamp = 1614265330
	vectorPayload   = `{"test": 2432232314}`
	vectorSignature = "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="
)

func TestSignReferenceVector(t *testing.T) {
	secret := MustParseSecret(vectorSecret)
	if got := Sign(vectorID, time.Unix(vectorTimestamp, 0), []byte(vectorPayload), secret); got != vectorSignature {
		t.Fatalf("got %s, want %s", got, vectorSignature)
	}
	// The reference libraries also take the secret without its prefix.
	bare := MustParseSecret(strings.TrimPrefix(vectorSecret, "whsec_"))
	if got := Sign(vectorID, time.Unix(vectorTimestamp, 0), []byte(vectorPayload), bare); got != vectorSignature {
		t.Fatalf("got %s without the prefix", got)
	}
}

func TestSignWithSeveralSecrets(t *testing.T) {
	old, current := MustParseSecret(vectorSecret), NewSecret()
	got := Sign(vectorID, time.Unix(vectorTimestamp, 0), []byte(vectorPayload), current, old)
	sigs := strings.Split(got, " ")
	if len(sigs) != 2 || sigs[1] != vectorSignature || !strings.HasPrefix(sigs[0], "v1,") {
		t.Fatalf("%q", got)
	}
	if Sign("id", time.Now(), nil) != "" {
		t.Fatal("signed without a secret")
	}
}

// headersAt returns the headers of the reference message signed at at.
func headersAt(at time.Time) http.Header {
	h := http.Header{}
	SetHeaders(h, vectorID, at, []byte(vectorPayload), MustParseSecret(vectorSecret))
	return h
}

// TestVerifyReferenceCases runs the cases of the reference libraries' tests.
func TestVerifyReferenceCases(t *testing.T) {
	now := time.Unix(1700000000, 0)
	secret := MustParseSecret(vectorSecret)
	cases := []struct {
		name   string
		at     time.Time
		modify func(http.Header)
		ignore bool
		want   error
	}{
		{name: "valid signature is valid", at: now},
		{name: "missing id", at: now, modify: func(h http.Header) { h.Del(HeaderID) }, want: ErrMissingHeaders},
		{name: "missing timestamp", at: now, modify: func(h http.Header) { h.Del(HeaderTimestamp) }, want: ErrMissingHeaders},
		{name: "missing signature", at: now, modify: func(h http.Header) { h.Del(HeaderSignature) }, want: ErrMissingHeaders},
		{name: "invalid signature", at: now, want: ErrNoMatch,
			modify: func(h http.Header) { h.Set(HeaderSignature, "v1,Ceo5qEr07ixe2NLpvHk3FH9bwy/WavXrAFQ/9tdO6mc=") }},
		{name: "partial signature", at: now, modify: func(h http.Header) { h.Set(HeaderSignature, "v1,") }, want: ErrNoMatch},
		{name: "old timestamp", at: now.Add(-DefaultTolerance - time.Second), want: ErrTooOld},
		{name: "new timestamp", at: now.Add(DefaultTolerance + time.Second), want: ErrTooNew},
		{name: "edge of tolerance", at: now.Add(-DefaultTolerance)},
		{name: "valid multi sig", at: now, modify: func(h http.Header) {
			h.Set(HeaderSignature, strings.Join([]string{
				"v1,Ceo5qEr07ixe2NLpvHk3FH9bwy/WavXrAFQ/9tdO6mc=",
				"v2,Ceo5qEr07ixe2NLpvHk3FH9bwy/WavXrAFQ/9tdO6mc=",
				h.Get(HeaderSignature),
				"v1,Ceo5qEr07ixe2NLpvHk3FH9bwy/WavXrAFQ/9tdO6mc=",
			}, " "))
		}},
		{name: "entry without a comma first", at: now, modify: func(h http.Header) { h.Set(HeaderSignature, "v1 "+h.Get(HeaderSignature)) }},
		{name: "malformed entry first", at: now,
			modify: func(h http.Header) { h.Set(HeaderSignature, ",,, v1,not,base64  "+h.Get(HeaderSignature)) }},
		{name: "another version", at: now, want: ErrNoMatch,
			modify: func(h http.Header) { h.Set(HeaderSignature, strings.Replace(h.Get(HeaderSignature), "v1,", "v2,", 1)) }},
		{name: "trailing data", at: now, want: ErrNoMatch,
			modify: func(h http.Header) { h.Set(HeaderSignature, h.Get(HeaderSignature)+",extra") }},
		{name: "old timestamp ignoring tolerance", at: now.Add(-DefaultTolerance - time.Hour), ignore: true},
		{name: "new timestamp ignoring tolerance", at: now.Add(DefaultTolerance + time.Hour), ignore: true},
		{name: "changed timestamp ignoring tolerance", at: now, ignore: true, want: ErrNoMatch,
			modify: func(h http.Header) {
				h.Set(HeaderTimestamp, fmt.Sprint(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC).Unix()))
			}},
		{name: "unparsable timestamp", at: now, want: ErrInvalidHeaders, modify: func(h http.Header) { h.Set(HeaderTimestamp, "soon") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := headersAt(tc.at)
			if tc.modify != nil {
				tc.modify(h)
			}
			v := Verifier{Secrets: []Secret{secret}, Now: func() time.Time { return now }}
			if tc.ignore {
				v.Tolerance = -1
			}
			if err := v.Verify(h, []byte(vectorPayload)); !errors.Is(err, tc.want) || (tc.want == nil) != (err == nil) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}

// A secret left unset, as by a missing environment variable, must not let
// anyone forge a webhook signed with the empty key.
func TestVerifyRefusesEmptyAndShortSecrets(t *testing.T) {
	for _, tc := range []struct {
		secret Secret
		want   error
	}{
		{nil, ErrNoSecret},
		{Secret(""), ErrNoSecret},
		{Secret("short"), ErrSecretTooShort},
	} {
		h := http.Header{}
		SetHeaders(h, "id", time.Now(), []byte("forged"), tc.secret)
		if err := Verify(h, []byte("forged"), tc.secret); !errors.Is(err, tc.want) {
			t.Errorf("%d-byte secret: %v", len(tc.secret), err)
		}
		if err := Verify(h, []byte("forged"), NewSecret(), tc.secret); !errors.Is(err, tc.want) {
			t.Errorf("%d-byte secret beside a good one: %v", len(tc.secret), err)
		}
	}
}

func TestVerifyWithRotatedSecrets(t *testing.T) {
	old, current := NewSecret(), NewSecret()
	h := http.Header{}
	SetHeaders(h, "id", time.Now(), []byte("body"), old)
	if err := Verify(h, []byte("body"), current, old); err != nil {
		t.Fatal(err)
	}
	if err := Verify(h, []byte("body"), current); !errors.Is(err, ErrNoMatch) {
		t.Fatal(err)
	}
	if err := Verify(h, []byte("other"), old); !errors.Is(err, ErrNoMatch) {
		t.Fatal(err)
	}
	if err := Verify(h, []byte("body")); !errors.Is(err, ErrNoSecret) {
		t.Fatal(err)
	}
	if err := (Verifier{Secrets: []Secret{old}, Tolerance: time.Nanosecond, Now: func() time.Time { return time.Now().Add(time.Minute) }}).
		Verify(h, []byte("body")); !errors.Is(err, ErrTooOld) {
		t.Fatal(err)
	}
}

func TestSecrets(t *testing.T) {
	s := NewSecret()
	if len(s) != 32 {
		t.Fatalf("%d bytes", len(s))
	}
	back, err := ParseSecret(s.Encode())
	if err != nil || string(back) != string(s) || !strings.HasPrefix(s.Encode(), "whsec_") {
		t.Fatalf("%v %v", back, err)
	}
	if string(NewSecret()) == string(s) {
		t.Fatal("two secrets alike")
	}
	for _, bad := range []string{"", "whsec_", "whsec_not base64!"} {
		if _, err := ParseSecret(bad); err == nil {
			t.Fatalf("%q parsed", bad)
		}
	}
	for _, short := range []string{"bm9wZQ==", "whsec_bm9wZQ==", "whsec_" + base64.StdEncoding.EncodeToString(make([]byte, MinSecretLen-1))} {
		_, err := ParseSecret(short)
		if code, _ := errs.Code.From(err); !errors.Is(err, ErrSecretTooShort) || code != "HAIL_SECRET_TOO_SHORT" {
			t.Fatalf("%q: %v", short, err)
		}
	}
	if _, err := ParseSecret("whsec_" + base64.StdEncoding.EncodeToString(make([]byte, MinSecretLen))); err != nil {
		t.Fatal(err)
	}
	if _, err := ParseSecret("whsec_"); !errors.Is(err, ErrNoSecret) {
		t.Fatal(err)
	}
	if s.String() != "whsec_***" || fmt.Sprint(s) != "whsec_***" || fmt.Sprintf("%v", []Secret{s}) != "[whsec_***]" {
		t.Fatalf("%v shown", s)
	}
	var logged strings.Builder
	slog.New(slog.NewTextHandler(&logged, nil)).Info("x", "secret", s)
	if strings.Contains(logged.String(), s.Encode()[6:]) || !strings.Contains(logged.String(), "whsec_***") {
		t.Fatalf("logged %s", logged.String())
	}
	defer func() {
		if recover() == nil {
			t.Fatal("no panic")
		}
	}()
	MustParseSecret("")
}

func TestVerifyRequest(t *testing.T) {
	secret := NewSecret()
	v := Verifier{Secrets: []Secret{secret}, MaxBody: 10}
	request := func(body string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/hooks", strings.NewReader(body))
		SetHeaders(r.Header, "id", time.Now(), []byte(body), secret)
		return r
	}
	r := request("payload")
	body, err := v.VerifyRequest(r)
	if err != nil || string(body) != "payload" {
		t.Fatalf("%q %v", body, err)
	}
	again, _ := io.ReadAll(r.Body)
	if string(again) != "payload" {
		t.Fatalf("body read again as %q", again)
	}
	if _, err := v.VerifyRequest(request("far too long a payload")); !errors.Is(err, ErrBodyTooLarge) {
		t.Fatal(err)
	}
	r = request("payload")
	r.Header.Set(HeaderSignature, "v1,bad")
	if _, err := v.VerifyRequest(r); !errors.Is(err, ErrNoMatch) {
		t.Fatal(err)
	}
	r = request("")
	r.Body = io.NopCloser(iotest.ErrReader(errors.New("cut")))
	if _, err := v.VerifyRequest(r); err == nil || !strings.Contains(err.Error(), "cut") {
		t.Fatal(err)
	}
	r = request("")
	r.Body = nil
	if _, err := (Verifier{Secrets: []Secret{secret}}).VerifyRequest(r); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkSign(b *testing.B) {
	secret, payload, at := NewSecret(), []byte(strings.Repeat("x", 1024)), time.Now()
	for b.Loop() {
		Sign("msg_1", at, payload, secret)
	}
}

func BenchmarkVerify(b *testing.B) {
	secret, payload := NewSecret(), []byte(strings.Repeat("x", 1024))
	h := http.Header{}
	SetHeaders(h, "msg_1", time.Now(), payload, secret)
	for b.Loop() {
		if err := Verify(h, payload, secret); err != nil {
			b.Fatal(err)
		}
	}
}
