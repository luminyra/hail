package hail

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/luminyra/resil"
	"github.com/luminyra/trans/client"
)

// DefaultTimeout is how long an endpoint has to answer an attempt, within
// the 15 to 30 seconds Standard Webhooks recommends.
const DefaultTimeout = 15 * time.Second

// DefaultMaxResponse is how much of an answer Sender reads and keeps in a
// StatusError.
const DefaultMaxResponse = 4 << 10

// StatusError reports an endpoint's answer other than 2xx.
type StatusError struct {
	// Code is the HTTP status code.
	Code int
	// RetryAfter is the wait the Retry-After header asked for, if any.
	RetryAfter time.Duration
	// retryAfterGiven records a valid Retry-After header, which may ask
	// for no wait at all.
	retryAfterGiven bool
	// Body is the start of the answer, up to Sender.MaxResponse bytes. It
	// is not part of Error, since the receiver wrote it.
	Body []byte
}

// Error reports the status code.
func (e *StatusError) Error() string { return "hail: endpoint answered " + strconv.Itoa(e.Code) }

// Gone reports a 410 Gone, by which a receiver asks for no more webhooks.
func (e *StatusError) Gone() bool { return e.Code == http.StatusGone }

// Throttled reports an answer that asks to slow down: 429, 502, 503 or 504,
// or any with a Retry-After header.
func (e *StatusError) Throttled() bool {
	switch e.Code {
	case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return e.RetryAfter > 0 || e.retryAfterGiven
}

// Sender posts deliveries over HTTP, signed as Standard Webhooks describes.
// The zero value is ready to use, and safe for concurrent use. Its Send
// method is the default Handler of a Dispatcher.
type Sender struct {
	// Client sends the requests. Nil means a client that refuses
	// loopback, private, link-local and other internal addresses with a
	// github.com/luminyra/trans/client Guard, against server-side request forgery,
	// and follows no redirect, since a redirect is no acceptance and
	// following one would carry the signed payload wherever it points. A
	// Client given here, such as one for endpoints on a private network,
	// should not follow redirects either.
	Client *http.Client
	// Timeout bounds each attempt. Zero means DefaultTimeout.
	Timeout time.Duration
	// UserAgent is sent as the User-Agent header. Empty means "hail".
	UserAgent string
	// ContentType is sent as the Content-Type header. Empty means
	// application/json.
	ContentType string
	// MaxResponse bounds how much of an answer is read. Zero means
	// DefaultMaxResponse.
	MaxResponse int64
	// Now dates each attempt. Nil means time.Now.
	Now func() time.Time
	// Accept, when set, is asked about every 2xx answer, with the start of
	// its body, up to MaxResponse bytes. An error fails the attempt, which
	// is retried like any other failure. Use it for receivers that report
	// a refusal in the body of a 200, as many chat bot webhooks do.
	Accept func(resp *http.Response, body []byte) error
}

// ErrEndpointURL reports an endpoint URL that is not an absolute http or
// https URL. Send marks it with resil.Stop, since a retry cannot fix it.
var ErrEndpointURL = errors.New("hail: unusable endpoint URL")

// defaultClient refuses internal addresses, since tenants may choose their
// own URLs, follows no redirect, and keeps connections to an endpoint for
// the next round rather than opening them anew.
var defaultClient = func() *http.Client {
	guard, _ := client.NewGuard(client.GuardConfig{MaxRedirects: -1}) // a valid config
	base := http.DefaultTransport.(*http.Transport).Clone()
	base.MaxIdleConnsPerHost = DefaultInFlight
	return guard.Client(base)
}()

// Send posts the event's payload to the endpoint's URL, signed by each of
// its secrets as of now, so that a receiver can refuse a recorded request
// replayed later. It succeeds for a 2xx answer that Accept, if set, does
// not refuse, and returns a *StatusError for any other answer. The URL stays
// out of every error, since it may carry a credential of the receiver's.
//
// An endpoint without secrets, with an empty secret or one shorter than
// MinSecretLen, or with an unusable URL fails with an error marked with
// resil.Stop, since retrying cannot fix the configuration.
func (s *Sender) Send(ctx context.Context, d Delivery) error {
	ep := d.Endpoint
	if err := checkSecrets(ep.Secrets); err != nil {
		return resil.Stop(err)
	}
	target, err := url.Parse(ep.URL)
	if err != nil || target.Scheme != "http" && target.Scheme != "https" || target.Host == "" {
		return resil.Stop(ErrEndpointURL)
	}
	ctx, cancel := context.WithTimeout(ctx, cmp.Or(s.Timeout, DefaultTimeout))
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(d.Event.Payload))
	if err != nil {
		return resil.Stop(ErrEndpointURL)
	}
	for name, values := range ep.Header {
		req.Header[http.CanonicalHeaderKey(name)] = values
	}
	now := time.Now
	if s.Now != nil {
		now = s.Now
	}
	req.Header.Set("Content-Type", cmp.Or(s.ContentType, "application/json"))
	req.Header.Set("User-Agent", cmp.Or(s.UserAgent, "hail"))
	SetHeaders(req.Header, d.Event.ID, now(), d.Event.Payload, ep.Secrets...)
	client := s.Client
	if client == nil {
		client = defaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		if failed, ok := errors.AsType[*url.Error](err); ok {
			err = failed.Err
		}
		return fmt.Errorf("hail: post: %w", err)
	}
	// The answer is read, up to a bound, so that the connection is used
	// again.
	body, _ := io.ReadAll(io.LimitReader(resp.Body, cmp.Or(s.MaxResponse, DefaultMaxResponse)))
	_ = resp.Body.Close()
	if resp.StatusCode/100 == 2 {
		if s.Accept != nil {
			if err := s.Accept(resp, body); err != nil {
				return fmt.Errorf("hail: endpoint refused: %w", err)
			}
		}
		return nil
	}
	wait, given := resil.ParseRetryAfter(resp.Header.Get("Retry-After"), now())
	return &StatusError{Code: resp.StatusCode, RetryAfter: min(wait, maxRetryAfter), retryAfterGiven: given, Body: body}
}

// maxRetryAfter bounds a Retry-After header, which the dispatcher caps
// further at its longest retry delay.
const maxRetryAfter = 7 * 24 * time.Hour
