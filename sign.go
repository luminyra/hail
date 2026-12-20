package hail

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/luminyra/errs"
)

// The headers of a signed webhook, as Standard Webhooks names them.
const (
	HeaderID        = "webhook-id"
	HeaderTimestamp = "webhook-timestamp"
	HeaderSignature = "webhook-signature"
)

// secretPrefix marks a serialized symmetric secret.
const secretPrefix = "whsec_"

// DefaultTolerance is how far the timestamp of a webhook may be from the
// receiver's clock, either way, before Verify refuses it as a replay.
const DefaultTolerance = 5 * time.Minute

// MinSecretLen is the fewest bytes a secret that ParseSecret accepts may
// decode to. Standard Webhooks asks for 24 to 64 random bytes; anything under
// 16 is too short for an HMAC key.
const MinSecretLen = 16

// ErrSecretTooShort reports a secret that decodes to fewer than MinSecretLen
// bytes. It carries the code HAIL_SECRET_TOO_SHORT and, as a sentinel, no
// stack trace.
var ErrSecretTooShort = errs.Sentinel("hail: secret too short", errs.Code.Attr("HAIL_SECRET_TOO_SHORT"))

// DefaultMaxBody is how much of a request body Verifier.VerifyRequest reads
// unless told otherwise.
const DefaultMaxBody = 1 << 20

// The reasons a webhook fails verification. Each error Verify returns
// matches one of them with errors.Is.
var (
	// ErrMissingHeaders reports a request without one of the three webhook
	// headers.
	ErrMissingHeaders = errors.New("hail: missing webhook headers")
	// ErrInvalidHeaders reports a timestamp that is not a Unix time in
	// seconds.
	ErrInvalidHeaders = errors.New("hail: invalid webhook headers")
	// ErrTooOld reports a timestamp further in the past than the tolerance.
	ErrTooOld = errors.New("hail: webhook timestamp too old")
	// ErrTooNew reports a timestamp further in the future than the tolerance.
	ErrTooNew = errors.New("hail: webhook timestamp too new")
	// ErrNoMatch reports that no signature matched any secret.
	ErrNoMatch = errors.New("hail: no matching webhook signature")
	// ErrBodyTooLarge reports a request body over Verifier.MaxBody.
	ErrBodyTooLarge = errors.New("hail: webhook body too large")
	// ErrNoSecret reports verification or signing without a secret.
	ErrNoSecret = errors.New("hail: no webhook secret")
)

// Secret is a symmetric signing key. Standard Webhooks shows it to receivers
// as whsec_ followed by its base64 encoding, which Encode returns and
// ParseSecret reads. String and LogValue mask it, so that a secret printed or
// logged by mistake stays secret.
type Secret []byte

// NewSecret returns a random 32-byte secret, within the 24 to 64 bytes
// Standard Webhooks asks for. Give each endpoint its own.
func NewSecret() Secret {
	s := make(Secret, 32)
	_, _ = rand.Read(s) // never fails, as crypto/rand documents
	return s
}

// ParseSecret reads a secret serialized as whsec_ and base64, or as base64
// alone, as the reference libraries accept. An empty secret fails with
// ErrNoSecret, and one that decodes to fewer than MinSecretLen bytes with an
// error matching ErrSecretTooShort.
func ParseSecret(s string) (Secret, error) {
	key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(s, secretPrefix))
	if err != nil {
		return nil, errors.New("hail: secret is not base64")
	}
	if len(key) == 0 {
		return nil, ErrNoSecret
	}
	if len(key) < MinSecretLen {
		return nil, errs.Wrap(ErrSecretTooShort, fmt.Sprintf("hail: secret has %d bytes, want at least %d", len(key), MinSecretLen))
	}
	return key, nil
}

// checkSecrets refuses an empty list and any secret too short to be a key,
// above all an empty one, with which anyone could sign: a secret left unset
// in the environment must not verify or sign a webhook.
func checkSecrets(secrets []Secret) error {
	if len(secrets) == 0 {
		return ErrNoSecret
	}
	for _, s := range secrets {
		switch {
		case len(s) == 0:
			return ErrNoSecret
		case len(s) < MinSecretLen:
			return errs.Wrap(ErrSecretTooShort, fmt.Sprintf("hail: secret has %d bytes, want at least %d", len(s), MinSecretLen))
		}
	}
	return nil
}

// MustParseSecret is ParseSecret for secrets known to be valid, such as in
// tests. It panics on an error.
func MustParseSecret(s string) Secret {
	key, err := ParseSecret(s)
	if err != nil {
		panic(err)
	}
	return key
}

// Encode returns the secret as whsec_ followed by its base64 encoding, the
// form to show a receiver and to store.
func (s Secret) Encode() string { return secretPrefix + base64.StdEncoding.EncodeToString(s) }

// String masks the secret.
func (s Secret) String() string { return secretPrefix + "***" }

// LogValue masks the secret.
func (s Secret) LogValue() slog.Value { return slog.StringValue(s.String()) }

// signature returns the base64 HMAC-SHA256 of id.timestamp.payload.
func (s Secret) signature(id string, unix int64, payload []byte) string {
	mac := hmac.New(sha256.New, s)
	mac.Write([]byte(id + "." + strconv.FormatInt(unix, 10) + "."))
	mac.Write(payload)
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

// Sign returns the webhook-signature value of a webhook sent at at: a v1
// signature by each secret, separated by spaces. Signing with the old secret
// as well as the new one while receivers move to the new one rotates a
// secret without failing a delivery. Sign returns "" without secrets.
func Sign(id string, at time.Time, payload []byte, secrets ...Secret) string {
	sigs := make([]string, 0, len(secrets))
	for _, s := range secrets {
		sigs = append(sigs, "v1,"+s.signature(id, at.Unix(), payload))
	}
	return strings.Join(sigs, " ")
}

// SetHeaders sets the three webhook headers of a webhook sent at at, signed
// by each secret.
func SetHeaders(h http.Header, id string, at time.Time, payload []byte, secrets ...Secret) {
	h.Set(HeaderID, id)
	h.Set(HeaderTimestamp, strconv.FormatInt(at.Unix(), 10))
	h.Set(HeaderSignature, Sign(id, at, payload, secrets...))
}

// Verify checks a webhook's headers and payload with the secrets the
// receiver holds for its sender, and refuses a timestamp more than
// DefaultTolerance from now. It is Verifier.Verify with the defaults.
func Verify(h http.Header, payload []byte, secrets ...Secret) error {
	return Verifier{Secrets: secrets}.Verify(h, payload)
}

// Verifier checks webhooks on the receiving side. The zero value with
// Secrets set is ready to use.
type Verifier struct {
	// Secrets are those a valid signature may be made with. Holding the old
	// and the new one while a secret rotates accepts webhooks signed by
	// either.
	Secrets []Secret
	// Tolerance is how far a timestamp may be from Now, either way. Zero
	// means DefaultTolerance. A negative tolerance checks no timestamp,
	// which leaves replays undetected.
	Tolerance time.Duration
	// Now is the clock timestamps are checked against. Nil means time.Now.
	Now func() time.Time
	// MaxBody bounds the body VerifyRequest reads. Zero means
	// DefaultMaxBody.
	MaxBody int64
}

// Verify checks that the headers carry an ID, a timestamp within the
// tolerance and a v1 signature of the payload by one of the secrets. The
// signatures are compared in constant time. Use the ID, which is the same on
// every retry, to drop a webhook already handled.
func (v Verifier) Verify(h http.Header, payload []byte) error {
	if err := checkSecrets(v.Secrets); err != nil {
		return err
	}
	id, stamp, sigs := h.Get(HeaderID), h.Get(HeaderTimestamp), h.Get(HeaderSignature)
	if id == "" || stamp == "" || sigs == "" {
		return ErrMissingHeaders
	}
	unix, err := strconv.ParseInt(stamp, 10, 64)
	if err != nil {
		return fmt.Errorf("%w: timestamp %q", ErrInvalidHeaders, stamp)
	}
	if v.Tolerance >= 0 {
		tolerance := v.Tolerance
		if tolerance == 0 {
			tolerance = DefaultTolerance
		}
		now := time.Now
		if v.Now != nil {
			now = v.Now
		}
		at, current := time.Unix(unix, 0), now()
		switch {
		case current.Sub(at) > tolerance:
			return ErrTooOld
		case at.Sub(current) > tolerance:
			return ErrTooNew
		}
	}
	for _, s := range v.Secrets {
		want := []byte(s.signature(id, unix, payload))
		for entry := range strings.FieldsSeq(sigs) {
			version, sig, ok := strings.Cut(entry, ",")
			if ok && version == "v1" && hmac.Equal([]byte(sig), want) {
				return nil
			}
		}
	}
	return ErrNoMatch
}

// VerifyRequest reads and verifies the body of r and returns it. It leaves
// r.Body readable again from the start, so that a handler after it can
// decode it. A body over MaxBody fails with ErrBodyTooLarge.
func (v Verifier) VerifyRequest(r *http.Request) ([]byte, error) {
	limit := v.MaxBody
	if limit <= 0 {
		limit = DefaultMaxBody
	}
	var body []byte
	if r.Body != nil {
		var err error
		body, err = io.ReadAll(io.LimitReader(r.Body, limit+1))
		_ = r.Body.Close()
		if err != nil {
			return nil, fmt.Errorf("hail: read webhook body: %w", err)
		}
	}
	if int64(len(body)) > limit {
		return nil, ErrBodyTooLarge
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	if err := v.Verify(r.Header, body); err != nil {
		return nil, err
	}
	return body, nil
}
