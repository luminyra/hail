package bot

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/luminyra/hail"
	"github.com/luminyra/resil"
)

// HeaderFormat is the key of the hail event header, stored with the event
// and not sent, that tells Sender which format its payload is in.
const HeaderFormat = "hail-bot-format"

// Event renders an alert for a tenant's endpoint as a hail event, with the
// alert's type and the format in its headers, ready for Queue.Enqueue. Set
// its Key to order it among the tenant's other events.
func Event(tenant string, f Format, a Alert) (hail.Event, error) {
	payload, err := Render(f, a)
	if err != nil {
		return hail.Event{}, err
	}
	return hail.Event{Tenant: tenant, Type: a.Type, Payload: payload, Headers: map[string]string{HeaderFormat: string(f)}}, nil
}

// Endpoint returns the hail.Endpoint of a webhook, for a Resolver to
// return: a Standard endpoint is signed with secret, a whsec_ secret that
// it requires; a Feishu or DingTalk bot keeps its signing secret, if it
// has one, for Sender to sign with at the time of sending; WeCom and Slack
// take no secret. Set Types or Header on the result as needed. Errors
// name neither the URL nor the secret.
func Endpoint(rawURL string, f Format, secret string) (hail.Endpoint, error) {
	if !f.valid() {
		return hail.Endpoint{}, fmt.Errorf("%w %q", ErrFormat, f)
	}
	u, err := url.Parse(rawURL)
	if err != nil || u.Scheme != "http" && u.Scheme != "https" || u.Host == "" {
		return hail.Endpoint{}, errors.New("bot: the URL must be an http or https URL")
	}
	ep := hail.Endpoint{URL: rawURL}
	switch {
	case f == Standard:
		s, err := hail.ParseSecret(secret)
		if err != nil {
			return hail.Endpoint{}, fmt.Errorf("bot: a standard endpoint needs a whsec_ secret: %w", err)
		}
		ep.Secrets = []hail.Secret{s}
	case secret == "":
	case f.Signed():
		ep.Secrets = []hail.Secret{hail.Secret(secret)}
	default:
		return hail.Endpoint{}, fmt.Errorf("bot: a %s webhook takes no secret; its URL carries the credential", f)
	}
	return ep, nil
}

// filler signs the Standard Webhooks headers of chat bot requests, which
// hail.Sender requires and the bots ignore.
var filler = hail.NewSecret()

// Sender posts the events of Event to the endpoints of Endpoint. Its Send
// method is a hail.Handler, for DispatcherConfig.Send:
//
//   - A Standard event is sent by the embedded hail.Sender as it is.
//   - A Feishu or DingTalk event whose endpoint has a signing secret is
//     signed as the bot asks, at the time of the attempt: Feishu with
//     timestamp and sign in the body, DingTalk with them in the query.
//   - A Feishu, WeCom or DingTalk answer of 200 with a nonzero error code in
//     the body fails the attempt ([Accept]), so that hail retries it, as
//     it does a 429 or a 5xx.
//
// An event without the format header is sent as Standard. Configure the
// embedded hail.Sender as usual: its Client, Timeout, UserAgent and Now
// apply to every format, and its Accept, if set, is asked after the bot's
// own check. The zero value is ready to use.
type Sender struct {
	hail.Sender
}

// Send makes one attempt at a delivery.
func (s *Sender) Send(ctx context.Context, d hail.Delivery) error {
	f := Format(d.Event.Headers[HeaderFormat])
	if f == "" || f == Standard {
		return s.Sender.Send(ctx, d)
	}
	if !f.valid() {
		return resil.Stop(fmt.Errorf("%w %q", ErrFormat, f))
	}
	var secret string
	if len(d.Endpoint.Secrets) > 0 {
		secret = string(d.Endpoint.Secrets[0])
	}
	d.Endpoint.Secrets = []hail.Secret{filler}
	now := time.Now
	if s.Now != nil {
		now = s.Now
	}
	if secret != "" {
		switch f {
		case Feishu:
			payload, err := SignFeishu(d.Event.Payload, secret, now())
			if err != nil {
				return resil.Stop(err)
			}
			d.Event.Payload = payload
		case DingTalk:
			u, err := SignDingTalk(d.Endpoint.URL, secret, now())
			if err != nil {
				return err
			}
			d.Endpoint.URL = u
		}
	}
	hs := s.Sender
	if f.answersInBody() {
		hs.Accept = chain(Accept, s.Accept)
	}
	return hs.Send(ctx, d)
}

// Post sends one event to an endpoint at once, outside a queue, such as a
// test message: what came of it is returned rather than retried.
func (s *Sender) Post(ctx context.Context, ep hail.Endpoint, e hail.Event) error {
	return s.Send(ctx, hail.Delivery{Event: e, Endpoint: ep, Attempt: 1})
}

func chain(first, then func(*http.Response, []byte) error) func(*http.Response, []byte) error {
	if then == nil {
		return first
	}
	return func(resp *http.Response, body []byte) error {
		if err := first(resp, body); err != nil {
			return err
		}
		return then(resp, body)
	}
}

// Accept refuses a 2xx answer of a Feishu, WeCom or DingTalk bot whose body
// carries an error code, for hail.Sender.Accept: Feishu answers
// {"code":N,"msg":...} (or the older {"StatusCode":N,"StatusMessage":...}),
// WeCom and DingTalk {"errcode":N,"errmsg":...}, with N zero on success. A
// body that is not such JSON is accepted. Rate limits are refused this way
// too, such as WeCom's 45009, and retried with hail's backoff. Invalid UTF-8
// and NUL in the message do not reach the error.
func Accept(_ *http.Response, body []byte) error {
	var r struct {
		Code          *int64 `json:"code"`
		Msg           string `json:"msg"`
		StatusCode    *int64 `json:"StatusCode"`
		StatusMessage string `json:"StatusMessage"`
		ErrCode       *int64 `json:"errcode"`
		ErrMsg        string `json:"errmsg"`
	}
	if json.Unmarshal(body, &r, jsontext.AllowInvalidUTF8(true)) != nil {
		return nil
	}
	for _, c := range []struct {
		code *int64
		msg  string
	}{{r.Code, r.Msg}, {r.StatusCode, r.StatusMessage}, {r.ErrCode, r.ErrMsg}} {
		if c.code != nil && *c.code != 0 {
			return &CodeError{Code: *c.code, Message: strings.ReplaceAll(c.msg, "\x00", "")}
		}
	}
	return nil
}

// CodeError is a bot's refusal in the body of a 2xx answer.
type CodeError struct {
	Code    int64
	Message string
}

// Error reports the bot's code and message.
func (e *CodeError) Error() string { return fmt.Sprintf("bot answered code %d: %s", e.Code, e.Message) }

// SignFeishu adds the timestamp and signature that a Feishu or Lark bot
// with a signing secret checks to a message: the base64 HMAC-SHA256, keyed
// with the timestamp in seconds, a line feed and the secret, of nothing.
// The bot refuses a timestamp more than an hour from its clock.
func SignFeishu(payload []byte, secret string, at time.Time) ([]byte, error) {
	ts := strconv.FormatInt(at.Unix(), 10)
	mac := hmac.New(sha256.New, []byte(ts+"\n"+secret))
	sign := base64.StdEncoding.EncodeToString(mac.Sum(nil))
	var m map[string]jsontext.Value
	if err := json.Unmarshal(payload, &m); err != nil {
		return nil, errors.New("bot: the Feishu payload is not a JSON object")
	}
	m["timestamp"], _ = json.Marshal(ts)
	m["sign"], _ = json.Marshal(sign)
	return json.Marshal(m, json.Deterministic(true))
}

// SignDingTalk adds the timestamp and signature that a DingTalk robot with
// a signing secret checks to its URL: the base64 HMAC-SHA256, keyed with
// the secret, of the timestamp in milliseconds, a line feed and the
// secret. The robot refuses a timestamp more than an hour from its clock.
func SignDingTalk(rawURL, secret string, at time.Time) (string, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", errors.New("bot: unusable DingTalk URL")
	}
	ts := strconv.FormatInt(at.UnixMilli(), 10)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(ts + "\n" + secret))
	q := u.Query()
	q.Set("timestamp", ts)
	q.Set("sign", base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// Redact shows a webhook URL without its credentials, for logs and APIs:
// the scheme and host, and "/…" when a path or query followed. The user
// information, path, query and fragment, where bots keep their tokens,
// are left out. A URL that does not parse is shown as "(invalid URL)".
func Redact(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return "(invalid URL)"
	}
	out := u.Scheme + "://" + u.Host
	if u.Path != "" && u.Path != "/" || u.RawQuery != "" || u.Fragment != "" || u.Opaque != "" {
		out += "/…"
	}
	return out
}
