<img align="right" src="https://images.luminyra.dev/luminyra/github/hail/logo-v5.webp" alt="A sealed envelope with a coral loop around it." width="96" height="96">

# hail

[![Go Reference](https://pkg.go.dev/badge/github.com/luminyra/hail.svg)](https://pkg.go.dev/github.com/luminyra/hail)
[![CI](https://github.com/luminyra/hail/actions/workflows/ci.yml/badge.svg)](https://github.com/luminyra/hail/actions/workflows/ci.yml)
[![Go Report Card](https://goreportcard.com/badge/github.com/luminyra/hail)](https://goreportcard.com/report/github.com/luminyra/hail)
[![Go 1.27+](https://img.shields.io/badge/Go-1.27%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/doc/devel/release)

hail calls out to someone when something happens. It delivers webhooks from a Go service: events are committed to a PostgreSQL queue with the change they tell of, and a dispatcher posts each one, signed as [Standard Webhooks](https://www.standardwebhooks.com) describes, to the endpoint of the tenant it belongs to, retrying until it is accepted or too old.

- **Standard Webhooks on both sides.** `Sign` and `SetHeaders` for senders, `Verify`, `Verifier` and the ready-made `Receiver` handler for receivers, with several secrets for rotation, timestamp tolerance and the reference test vectors.
- **Transactional outbox.** `Queue.Enqueue` writes in your `*sql.Tx`, or the one your context carries, so no webhook is sent for a change rolled back and none is lost for one committed.
- **Isolation and order.** Each tenant's events go apart from the others', so a slow or failing endpoint delays no one else. Events of one key, such as a user, arrive one at a time and in commit order.
- **Many instances.** Any number of dispatchers share a queue; a lease lets one at a time send a tenant's events.
- **Polite retries.** Exponential backoff up to a lifetime, `Retry-After`, a tenant that accepts nothing left alone for longer each round, a dead-letter hook and a `410 Gone` hook.
- **Safe by default.** The default HTTP client refuses internal addresses and follows no redirect.
- **Chat bot alerts.** `hail/bot` renders alerts for Feishu (and Lark), WeCom, DingTalk and Slack bots, signs them as each bot asks and retries a refusal hidden in a 200; `hail/alertmanager` queues Prometheus Alertmanager notifications for them.

<p align="center">
  <img src="https://images.luminyra.dev/luminyra/github/hail/cover-v4.webp" alt="A ringing handbell sends a sequence of echoes across the page." width="640">
</p>

## Contents

- [When to use it](#when-to-use-it) · [Install](#install) · [Getting started](#getting-started)
- [Common tasks](#common-tasks) · [Alert chat bots](#alert-chat-bots) · [Receive Alertmanager alerts](#receive-alertmanager-alerts) · [How it works](#how-it-works) · [API at a glance](#api-at-a-glance) · [Development](#development)

## When to use it

Use hail when your service tells other systems of changes over HTTP: an auth service telling an app's backend that a user changed, a chat platform pushing messages to bots and integrations, an order system notifying a partner. Use it to receive Standard Webhooks too, from any sender. If the receivers are your own services on a message broker, publish with `dove` instead.

The queue runs on PostgreSQL. Delivery is at least once: a receiver drops a `webhook-id` it has handled.

## Install

```sh
go get github.com/luminyra/hail
```

Requires Go 1.27 or later. The module, `hail/bot` and `hail/alertmanager` included, imports the standard library and three Luminyra modules, `resil` for backoff and `trans` for the outbound guard, with what they import (`conc`, `errs`, `fp`, `veto`). It talks to PostgreSQL through `database/sql`; bring your driver, such as pgx's `stdlib`.

## Getting started

<p align="center"><a href="https://images.luminyra.dev/luminyra/github/hail/demo-v4.webp"><img src="https://images.luminyra.dev/luminyra/github/hail/demo-v4.webp" alt="The event and data change commit together. After HTTP 503 the dispatcher retries the signed POST and receives 204." width="760"></a></p>

Create the tables, tell the dispatcher where each tenant's endpoint is, enqueue in your transaction, and run the dispatcher.

```go
queue, err := hail.NewQueue(db, hail.QueueConfig{Table: "webhooks"})
if err != nil {
	return err
}
if err := queue.CreateTables(ctx); err != nil { // or add queue.Schema() to your migrations
	return err
}

resolver := hail.ResolverFunc(func(ctx context.Context, tenant string) (hail.Endpoint, error) {
	bot, err := bots.Get(ctx, tenant)
	if errors.Is(err, ErrNotFound) || bot.WebhookURL == "" {
		return hail.Endpoint{}, hail.ErrNoEndpoint
	}
	if err != nil {
		return hail.Endpoint{}, err
	}
	return hail.Endpoint{URL: bot.WebhookURL, Secrets: []hail.Secret{bot.Secret}}, nil
})
dispatcher, err := hail.NewDispatcher(queue, resolver, hail.DispatcherConfig{})
if err != nil {
	return err
}
if err := dispatcher.Start(ctx); err != nil {
	return err
}
defer dispatcher.Close()

// In the transaction that writes the message:
err = queue.Enqueue(ctx, tx, hail.Event{
	Tenant:  bot.ID,                 // whose endpoint
	Key:     conversation.ID,        // ordered within the tenant
	Type:    "message.created",      // for Endpoint.Types
	Payload: body,                   // sent as it is
})
```

The receiver checks each request and handles it:

```go
http.Handle("/hooks", &hail.Receiver{
	Verifier: hail.Verifier{Secrets: []hail.Secret{secret}},
	Handle: func(ctx context.Context, id string, body []byte) error {
		// Drop id if already handled, then act on body.
		return nil
	},
})
```

## Common tasks

### Sign and verify

`Sign(id, at, payload, secrets...)` returns the `webhook-signature` value: `v1,` and the base64 HMAC-SHA256 of `id.timestamp.payload`, once per secret, separated by spaces. `SetHeaders` sets `webhook-id`, `webhook-timestamp` and `webhook-signature` on an `http.Header`.

`Verify(header, payload, secrets...)` accepts a request if any `v1` signature matches any secret, compared in constant time, and its timestamp is within five minutes of now. `Verifier` sets the tolerance (negative turns the check off), the clock and `MaxBody` for `VerifyRequest`, which reads the body, verifies it and leaves `r.Body` readable again. It refuses to verify without secrets, or with an empty secret or one under `MinSecretLen`, with `ErrNoSecret` or `ErrSecretTooShort`, so that a secret left unset in the environment cannot let anyone sign. Errors match `ErrMissingHeaders`, `ErrInvalidHeaders`, `ErrTooOld`, `ErrTooNew`, `ErrNoMatch`, `ErrBodyTooLarge`, `ErrNoSecret` or `ErrSecretTooShort`.

A `Secret` is shown to receivers as `whsec_` and base64: `NewSecret` makes 32 random bytes, `Encode` serializes, `ParseSecret` reads with or without the prefix and refuses a secret under `MinSecretLen`, 16 bytes once decoded, with an error matching `ErrSecretTooShort` (code `HAIL_SECRET_TOO_SHORT`), or an empty one with `ErrNoSecret`. `String` and `LogValue` print `whsec_***`, so a secret logged by mistake stays secret. Give each endpoint its own.

To rotate a secret, return both from the resolver, new first: every request carries both signatures until the receiver has the new one, then drop the old.

### Receive webhooks

`Receiver` is the `http.Handler` of a webhook URL. It reads the body, verifies it with its `Verifier` and calls `Handle` with the `webhook-id` and the body. The answer tells the sender whether to try again:

| Answer | When |
| --- | --- |
| 204 | `Handle` returned nil, or an error marked with `resil.Stop`, which is logged |
| 500 | `Handle` returned any other error, which is logged: the sender tries again |
| 401 | The headers, timestamp or signature do not verify; the reason is logged at the debug level |
| 413 | The body is over `Verifier.MaxBody`, 1 MiB by default; an HTTP/1 connection is closed |
| 400, 405 | The body cannot be read; the method is not POST |

Mark an error with `resil.Stop` when no retry would help, such as a body that is not JSON. It is answered 204 because Standard Webhooks senders retry anything but a 2xx: hail's own dispatcher would send the webhook again for 72 hours and hold back the later events of its key.

```go
if err := json.Unmarshal(body, &event); err != nil {
	return resil.Stop(err)
}
```

When one URL takes the webhooks of several apps, each with its own secret, `SecretsFor` picks the secrets by the body, tried besides `Verifier.Secrets`. The body is not verified at that point, so use it for nothing else.

```go
SecretsFor: func(body []byte) []hail.Secret {
	var head struct {
		AppID string `json:"appId"`
	}
	_ = json.Unmarshal(body, &head)
	return secrets[head.AppID] // none for an unknown app, which is answered 401
},
```

For a handler with other answers, use `Verifier.VerifyRequest`.

### Enqueue in your transaction

```go
err := queue.Enqueue(ctx, tx, events...)
```

With a nil `tx`, `Enqueue` uses `QueueConfig.TxOf(ctx)`, such as `cask.DB.TxOf`, and else a transaction of its own. Enqueueing an event with a key takes a transaction-scoped lock on the tenant's key, so that the later of two transactions waits and its event is sent second. `Enqueue` takes the locks of its events in sorted order; a transaction that calls it several times should do so for keys in a consistent order, so two transactions cannot deadlock. Events without a key take no lock and are not ordered.

`QueueConfig.Accept(ctx, tx, event)` is asked about each event in the same transaction: refuse those of a tenant with no endpoint, or of a type no endpoint takes, and they are not stored at all. `Event.ID` defaults to a UUIDv7. `Event.Headers` is stored with the event and given to middleware, not sent: put a trace context there, or let `QueueConfig.Inject` do it ([Trace deliveries](#trace-deliveries)). `Queue.Purge(ctx, tenant)` drops a tenant's events, such as when it is deleted.

### Resolve endpoints

The dispatcher asks the `Resolver` once per round of a tenant's deliveries, so a changed URL or secret applies to the next attempt; cache in it if your lookup is slow. `ErrNoEndpoint`, or an empty `URL`, drops the round's events as `Discarded`. Any other error keeps them, without counting an attempt, and leaves the tenant for `Retry.Delay`.

A tenant has one endpoint. To fan out to several endpoints, make each one a tenant: enqueue an event per endpoint, with the endpoint's ID as `Tenant`. Each then has its own lane, order and backoff.

`Endpoint.Types` filters by event type, exactly or by a prefix ending in `*` such as `user.*`; others are dropped as `Filtered`. `Endpoint.Header` adds request headers, such as an authorization the receiver asked for; it cannot replace the webhook headers.

### Configure delivery

| `DispatcherConfig` | Default | Meaning |
| --- | --- | --- |
| `Interval` | 1s | Time between looks for work |
| `Retry` | 5s, ×2, up to 1h | Wait before the next attempt: `Delay`, `Multiplier`, `MaxDelay`, `Jitter` of a `resil.Retry` |
| `Lifetime` | 72h | Age at which a failing event is given up, after one last attempt |
| `InFlight` | 8 | Events of one tenant sent at a time, each of a different key |
| `Tenants` | 256 | Tenants one dispatcher sends to at a time |
| `Timeout` | 15s | Bound on each attempt; leases derive from it |
| `Send` | `(&Sender{}).Send` | The `Handler` that makes an attempt |
| `Middleware` | none | Wrappers around `Send`, the first outermost |
| `Extract` | none | Turns an event's headers into the context of its attempt |
| `Logger` | `slog.Default()` | Failures, warnings and dropped events, never payloads |

`Sender` posts with `Content-Type: application/json` and `User-Agent: hail` unless told otherwise, reads at most `MaxResponse` (4 KiB) of the answer, and keeps the URL out of its errors, since it may carry a credential. A 2xx answer is an acceptance, unless `Accept` refuses it: set `Accept` for receivers that answer 200 with an error code in the body, as many chat bot webhooks do. Any other answer is a `*StatusError` with the code, the `Retry-After` wait and the start of the body. An endpoint it cannot send to, without secrets, with an empty secret or one under `MinSecretLen`, or with a URL that is not absolute http or https (`ErrEndpointURL`), fails before sending; like any failure it is retried, so an endpoint fixed in the resolver is served on the next round.

### Protect against server-side request forgery

The default `Sender` client dials through a [`trans.Guard`](https://github.com/luminyra/trans): connections to loopback, private, link-local (including cloud metadata at 169.254.169.254), carrier-grade NAT and other internal addresses are refused after DNS resolution, so a tenant cannot point its webhook at your internal services. Refusals match `trans.ErrBlocked` and are retried like any failure, so a tenant that fixes its URL is served on the next round. Redirects are not followed.

When endpoints are on your private network, as for an internal backend, give the `Sender` a client of your own, guarded with the networks you allow:

```go
guard, err := trans.NewGuard(trans.GuardConfig{
	Allow:        []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")},
	MaxRedirects: -1,
})
if err != nil {
	return err
}
cfg := hail.DispatcherConfig{Send: (&hail.Sender{Client: guard.Client(nil)}).Send}
```

### Handle outcomes, dead letters and gone endpoints

`OnOutcome(ctx, Outcome)` is told of each event once its outcome is recorded: `Delivered`, `Failed` (with the `Retry` wait), `Expired`, `Discarded` or `Filtered`, with the attempt number, error and duration. Use it for metrics or an audit log.

`DeadLetter(ctx, event, err)` gets each event given up, with its last error, before it is dropped: when it fails at or past its lifetime, or its handler marks the failure with `resil.Stop`. A failed hook is retried with the stored error text and backoff, without resending the webhook. Run the updated `CreateTables` or `Schema` before upgrading to add `dead_letter_pending`.

`Gone(ctx, tenant, endpoint)` is told of a `410 Gone`, by which Standard Webhooks lets a receiver ask for no more. Disable the endpoint, so the resolver returns `ErrNoEndpoint`; until then the event is retried like any failure.

### Trace deliveries

An event is delivered later, and elsewhere, than the request that enqueued it. To keep them in one trace, `QueueConfig.Inject(ctx, headers)` writes fields of the context of `Enqueue` into an empty map stored with each event, under the event's own `Headers`, and `DispatcherConfig.Extract(ctx, headers)` turns them back into the context of each attempt, which `Send`, `Middleware`, the logger, `OnOutcome`, `DeadLetter` and `Gone` then get. Both take the map an OpenTelemetry propagator takes as a `propagation.MapCarrier`, so W3C Trace Context carries the trace with no tracing code in hail:

```go
prop := propagation.TraceContext{}
queue, err := hail.NewQueue(db, hail.QueueConfig{
	Inject: func(ctx context.Context, h map[string]string) { prop.Inject(ctx, propagation.MapCarrier(h)) },
})
// ...
dispatcher, err := hail.NewDispatcher(queue, resolver, hail.DispatcherConfig{
	Extract: func(ctx context.Context, h map[string]string) context.Context {
		return prop.Extract(ctx, propagation.MapCarrier(h))
	},
	Middleware: []hail.Middleware{traced}, // starts a span per attempt
})
```

`Extract` makes the enqueuing span the parent of what the attempt starts. To start each delivery in a trace of its own instead, linked to that span as the OpenTelemetry messaging conventions describe, start the span in a `Middleware` with `trace.WithNewRoot()` and `trace.WithLinks(trace.LinkFromContext(ctx))`.

Headers set by hand work too: put the trace context in `Event.Headers` and continue it in a `Middleware`, such as an adapter to a `dove.Middleware` like `oteldove.Middleware`:

```go
func fromDove(m dove.Middleware) hail.Middleware {
	return func(next hail.Handler) hail.Handler {
		return func(ctx context.Context, d hail.Delivery) error {
			h := m(func(ctx context.Context, _ dove.Message) error { return next(ctx, d) })
			return h(ctx, dove.Message{ID: d.Event.ID, Topic: "webhook", Key: d.Event.Key, Headers: d.Event.Headers, Payload: d.Event.Payload})
		}
	}
}
```

### Run it in a service

`Start`, `Wait`, `Shutdown` and `Close` make the dispatcher a `srv` endpoint: `app.Add(srv.Serve("webhooks", dispatcher))`. Run `Dispatcher.Sweep` now and then, such as hourly with `tick`: it drops events a day past their lifetime, which only a backlog too long to work through leaves behind, and leases that long expired.

## Alert chat bots

Package `github.com/luminyra/hail/bot` sends alerts for people to the incoming webhooks of chat bots, through the same queue, so they are retried, ordered and dead-lettered like any webhook. A `bot.Alert` has a `Type` (the hail event type), a `Source` shown as `[source]` before the title, a `Title`, a plain `Text` whose line breaks are kept, a `Severity` (`Info`, `Warning`, the default, or `Critical`; `ParseSeverity` reads the usual spellings), a `Resolved` flag, `Fields` shown as names and values, a `Link` with its `LinkText`, a `Time`, and the `Data` sent to machines.

| `bot.Format` | Message |
| --- | --- |
| `Standard` | Standard Webhooks JSON, `{"type", "timestamp", "data"}`, signed with a `whsec_` secret |
| `Feishu` | an interactive card whose header is red (critical), orange (warning), blue (info) or green (resolved), with the text as markdown, the fields, a button for the link and a note with the status and time |
| `WeCom` | markdown, the status in `warning`, `comment` or `info` color |
| `DingTalk` | markdown, with the heading as the title notifications show |
| `Slack` | Block Kit (header, section, fields, a button, context) with the alert in one line as the plain `text` fallback |

Invalid links are omitted with a warning. Supply an absolute HTTP or HTTPS URL. The warning omits the URL. Markdown text uses full-width brackets, parentheses, angle brackets, stars and backticks on WeCom, DingTalk and Feishu. WeCom also neutralizes hash marks, DingTalk hash marks and underscores, and Feishu underscores and tildes. Slack encodes ampersands and angle brackets as complete entities. Plain-text titles and buttons use native fields. Overlong Markdown links are omitted as a unit.

To check rendering on a real bot, export HAIL_BOT_URL and optionally HAIL_BOT_SECRET in a private shell. Run the following once per format (wecom, dingtalk, feishu or slack). This sends one live sample.

    HAIL_SEND_SAMPLE=yes HAIL_BOT_FORMAT=wecom go test -count=1 -run '^TestLiveBotSample$' ./bot

Feishu's international edition, Lark (`open.larksuite.com`), takes the same messages: use `Feishu` for both. Messages are cut to what the bots take, such as WeCom's 4096 bytes of markdown and Slack's 150-character header, at a character boundary.

```go
resolver := hail.ResolverFunc(func(ctx context.Context, tenant string) (hail.Endpoint, error) {
	ch, err := channels.Get(ctx, tenant) // URL, format and secret, as you store them
	if errors.Is(err, ErrNotFound) {
		return hail.Endpoint{}, hail.ErrNoEndpoint
	}
	if err != nil {
		return hail.Endpoint{}, err
	}
	return bot.Endpoint(ch.URL, ch.Format, ch.Secret)
})
sender := &bot.Sender{UserAgent: "billing"}
dispatcher, err := hail.NewDispatcher(queue, resolver, hail.DispatcherConfig{Send: sender.Send})

// Where it happens:
e, err := bot.Event(ch.ID, ch.Format, bot.Alert{
	Type: "payment.failing", Source: "billing", Title: "Payment provider failing",
	Text: "12% of charges failed in the last 5 minutes", Severity: bot.Critical,
})
err = queue.Enqueue(ctx, tx, e)
```

`bot.Event` renders the alert and records its format in the event's headers, which are stored and not sent. `bot.Endpoint(url, format, secret)` checks the URL and secret and returns the `hail.Endpoint`: `Standard` requires a `whsec_` secret; Feishu and DingTalk take the signing secret of a bot that has one; WeCom and Slack take none, since their URL is the credential. `bot.Sender` wraps a `hail.Sender`, whose `Client`, `Timeout`, `UserAgent` and `Now` apply to every format. At each attempt it signs a Feishu message (`timestamp` and `sign` in the body) or a DingTalk URL (`timestamp` and `sign` in the query), so a retry hours later still carries a fresh signature (a Feishu payload it cannot sign is given up at once with `resil.Stop`), and it fails a 200 from Feishu, WeCom or DingTalk whose body has a nonzero `code`, `StatusCode` or `errcode` (`bot.Accept`, a `*bot.CodeError`), so that a refused or throttled message is retried like a 5xx. `Sender.Post` sends one event at once, such as a test message. `SignFeishu`, `SignDingTalk` and `Accept` are exported for senders of their own.

Bot URLs carry credentials. `bot.Redact(url)` shows only the scheme and host, such as `https://qyapi.weixin.qq.com/…`, for logs and APIs; no error of the package includes a URL or a secret, and the signing secret stays in the `hail.Endpoint`'s masked `Secret`.

Bots limit how fast they take messages, roughly: a WeCom group bot 20 a minute, a Feishu or Lark custom bot 100 a minute and 5 a second, a DingTalk robot 20 a minute, a Slack incoming webhook one a second. Send few, grouped messages; `DispatcherConfig.InFlight: 1` posts one message of a bot at a time, and a throttled message is retried with backoff. A DingTalk robot with a keyword check needs the keyword in each message: put it in `Source`.

## Receive Alertmanager alerts

Package `github.com/luminyra/hail/alertmanager` turns Prometheus Alertmanager into a sender of chat bot messages. `alertmanager.Receiver` is the `http.Handler` of a `webhook_config`: it reads each notification (payload version 4), maps it to a `bot.Alert` and enqueues it, rendered for each `Target` (a hail tenant and its `bot.Format`), in one transaction, keyed by the group so that a group's messages arrive in order. It answers 200 once queued, 500 when the queue fails, which Alertmanager retries, and 400, 401, 405 or 413 otherwise.

```go
http.Handle("POST /alertmanager", &alertmanager.Receiver{
	Queue:   queue,
	Source:  "prod",
	Token:   os.Getenv("ALERTMANAGER_TOKEN"), // required unless AllowUnauthenticated is explicitly true
	Targets: []alertmanager.Target{{Tenant: "oncall-feishu", Format: bot.Feishu}, {Tenant: "oncall-wecom", Format: bot.WeCom}},
})
```

A notification becomes one message: the common `summary` annotation, else the `alertname`, with the count of firing and resolved alerts as the title; the most urgent `severity` label of its firing alerts; a line per alert with its `summary` (or `alertname`), `description` and the labels it does not share with the group; the common labels as fields; and Alertmanager's URL as the link. A notification of one alert links its `generatorURL` instead. It is resolved, and green, when all its alerts are, and its type is `alertmanager.firing` or `alertmanager.resolved`. `Split: true` sends a message per alert instead; `Group` and `Single` do the mapping for handlers of your own. A `Standard` target gets the whole notification as `data`.

Grouping, inhibition, silences and repeats stay in Alertmanager. Given the bots' limits, group broadly and not too often:

```yaml
route:
  receiver: chat
  group_by: [alertname, cluster]  # one message per rule and cluster, not per instance
  group_wait: 30s                 # gather the alerts that fire together
  group_interval: 5m              # at most one update per group every 5 minutes
  repeat_interval: 4h
receivers:
  - name: chat
    webhook_configs:
      - url: https://service.internal/alertmanager
        send_resolved: true
        max_alerts: 20            # the rest is counted as "and N more"
        http_config:
          authorization:
            credentials_file: /etc/alertmanager/chat-token
```

## How it works

The queue has two tables: the events, with a sequence, tenant, key, type, headers, payload, creation time, attempt count, due time and last error; and the leases, one row per tenant being sent, with its owner, expiry and the number of rounds in a row it accepted nothing.

Every `Interval` the dispatcher lists, in random order, tenants that have an event due whose key has no older event, and that no live lease holds. It finds the tenants with events by skipping through an index one tenant at a time, and checks each in the index of due events, so the look costs one probe per tenant with events, however long their backlog. It claims a lease on as many as it has free `Tenants` slots and drains each in rounds. A round renews the lease, takes up to `InFlight` due events, oldest due first and at most one per key, resolves the endpoint, and sends them side by side.

An accepted event is deleted. A failed one is postponed by the backoff of its attempt, or the endpoint's `Retry-After` if longer, and so are the later events of its key: they cannot go before it, and keeping them out of the due set keeps the look cheap while an endpoint is down. An event past its lifetime gets one last attempt, then goes to `DeadLetter` and is deleted.

The rounds go on while events are due. A round in which the endpoint accepts nothing ends the drain and keeps the lease for the backoff of the number of such rounds in a row, so a dead endpoint is tried less and less often, and the events not tried keep their attempts. A round in which the endpoint asks to slow down (429, 502, 503, 504 or `Retry-After`) keeps the lease that long. Otherwise the lease is deleted when nothing is due. A round is bounded by `Timeout` plus 10 seconds and the lease by 10 seconds more, so nothing is sent or recorded once another dispatcher may have taken the tenant over; if the outcome of an attempt cannot be recorded, the tenant is left for `Retry.Delay` rather than sent again at once.

`Shutdown(ctx)` starts no more rounds and lets attempts under way finish and be recorded. When `ctx` ends, or on `Close()`, attempts under way are abandoned: they do not count, the tenant's lease is released, and they are made again later, by this instance or another. Outcomes already known are still recorded, within 5 seconds.

## API at a glance

| Task | API |
| --- | --- |
| Sign a webhook | `Sign`, `SetHeaders`, `HeaderID`, `HeaderTimestamp`, `HeaderSignature` |
| Verify a webhook | `Verify`, `Verifier.Verify`, `Verifier.VerifyRequest`, `DefaultTolerance` |
| Receive webhooks | `Receiver`, `Receiver.Handle`, `Receiver.SecretsFor` |
| Manage secrets | `Secret`, `NewSecret`, `ParseSecret`, `MustParseSecret`, `Secret.Encode`, `MinSecretLen`, `ErrSecretTooShort` |
| Store events | `NewQueue`, `QueueConfig`, `Queue.Enqueue`, `Queue.Purge`, `Event` |
| Carry context to delivery | `QueueConfig.Inject`, `DispatcherConfig.Extract` |
| Create tables | `Schema`, `Queue.Schema`, `Queue.CreateTables`, `DefaultTable` |
| Find endpoints | `Resolver`, `ResolverFunc`, `Endpoint`, `ErrNoEndpoint` |
| Deliver | `NewDispatcher`, `DispatcherConfig`, `Dispatcher.Start`, `Wait`, `Shutdown`, `Close`, `Sweep` |
| Send over HTTP | `Sender`, `StatusError`, `ErrEndpointURL`, `Handler`, `Middleware`, `Delivery` |
| Observe | `Outcome`, `Result`, `DispatcherConfig.OnOutcome`, `DeadLetter`, `Gone` |
| Alert chat bots | `bot.Alert`, `bot.Format`, `bot.ParseFormat`, `bot.Severity`, `bot.ParseSeverity`, `bot.Field`, `bot.Render`, `bot.Event`, `bot.Endpoint`, `bot.Sender`, `bot.Accept`, `bot.CodeError`, `bot.SignFeishu`, `bot.SignDingTalk`, `bot.Redact` |
| Receive Alertmanager alerts | `alertmanager.Receiver`, `alertmanager.Target`, `alertmanager.Parse`, `alertmanager.Message`, `alertmanager.Group`, `alertmanager.Single` |

## Development

`make check` checks formatting and module metadata, vets, runs shuffled race tests with 95% statement coverage and runs the examples. Unit tests need no database: the dispatcher runs against an in-memory store that follows the queue's SQL, and the queue's statements run through a fake `database/sql` driver. Signing is tested against the vectors and cases of the Standard Webhooks reference libraries.

`make integration` starts PostgreSQL 18.7 in Docker and runs the queue and dispatcher against it, from [internal/integration](internal/integration), a separate module that holds the driver. Use `make bench` to measure signing and verification.

## Versioning

hail follows [semantic versioning](https://semver.org/). Minor releases before v1.0 may change the API. Changes are listed in the [changelog](CHANGELOG.md).

## Contributing

Questions, bug reports and pull requests are welcome. See the [contributing guide](https://github.com/luminyra/.github/blob/main/CONTRIBUTING.md) and [security policy](https://github.com/luminyra/.github/blob/main/SECURITY.md).

hail is released under the [MIT License](LICENSE).
