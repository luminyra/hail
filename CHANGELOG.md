# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.10.1] - 2026-12-29

Released as `v0.10.1`.

### Dependencies

- [`hail`](https://github.com/luminyra/hail/compare/v0.10.0...v0.10.1) updates its Go module dependencies, including `resil v0.8.1`, `trans v0.8.1`.

## [0.10.0] - 2026-12-23

Released as `v0.10.0`.

### Added

- `Receiver`, the `http.Handler` of a webhook URL: it reads the body, verifies it and calls `Handle` with the `webhook-id` and the body. It answers 204, 500 when `Handle` fails so that the sender tries again, 401 without a valid signature, 413 to a body over `Verifier.MaxBody`, closing the connection as `http.MaxBytesReader` does, and 405 to anything but POST. An error marked with `resil.Stop` is logged and answered 204, since senders retry anything else. `SecretsFor` picks secrets by the body, for a URL that takes the webhooks of several apps.

## [0.9.3] - 2026-12-22

Released as `v0.9.3`.

### Fixed

- A failure whose text holds NUL or invalid UTF-8, such as a bot's error message, is recorded like any other. Before, PostgreSQL refused the statement, so the attempt was not counted and the event was sent again every few seconds, without backoff, until its lifetime ran out. Invalid UTF-8 is stored as U+FFFD and NUL is left out.
- `bot.Render` and `bot.Event` replace invalid UTF-8 in an alert with U+FFFD. Before, rendering failed with an error in every format but `WeCom`, depending on the field, and the alert was never queued.
- `bot.Accept` refuses an answer with an error code whose message is not valid UTF-8. Before, it took such a refusal for an acceptance and the alert was lost.

## [0.9.2] - 2026-12-21

Released as `v0.9.2`.

### Changed

- Retract `v0.9.0`: it stopped retrying misconfigured endpoints and DingTalk signing failures, contrary to the documented behavior; use v0.9.1 or later.

## [0.9.1] - 2026-12-20

Released as `v0.9.1`.

### Fixed

- `Sender.Send` and `bot.Sender` retry a misconfigured endpoint again, as documented, instead of marking the error with `resil.Stop` as v0.9.0 did: the resolver is asked each round, so an endpoint fixed there is served on the next one. Empty and short secrets are still refused, now retried like the other configuration errors, and an unusable URL still matches `ErrEndpointURL`.

## [0.9.0] - 2026-12-20

Released as `v0.9.0`.

### Changed

- `Verify`, `Verifier.Verify` and `Sender.Send` refuse an empty secret, or one shorter than `MinSecretLen`, with `ErrNoSecret` or `ErrSecretTooShort`, even beside a valid one. Before, a secret left unset, as by a missing environment variable, made the HMAC key empty, and anyone could sign a webhook that verified.
- `Sender.Send` marks a configuration error with `resil.Stop`: no or bad secrets, and an unusable endpoint URL, which now matches the new `ErrEndpointURL`. The event is given up at once rather than retried until its lifetime ends. `bot.Sender` does the same for a DingTalk URL it cannot sign.

### Fixed

- `internal/integration` requires trans v0.7.0 like the root module, so `make integration` runs again with `GOWORK=off`. `make tidy` and `make vet` now cover it, so CI catches a stale integration module.
- Dispatcher tests that proved nothing more was sent by sleeping run in `testing/synctest` bubbles.

## [0.8.1] - 2026-12-18

Released as `v0.8.1`.

### Changed

- Requires trans v0.7.0 and refuses internal addresses with its `trans/client` guard; `errors.Is(err, client.ErrBlocked)` replaces `trans.ErrBlocked` for a blocked delivery.

## [0.8.0] - 2026-12-18

Released as `v0.8.0`.

### Changed

- `Sender` reads `Retry-After` with `resil.ParseRetryAfter` from resil v0.7.0, still capped at seven days. A valid header that asks for no wait, `0` or a past date, now makes `StatusError.Throttled` true, as its documentation says; delay-seconds must be plain digits, so `+5` is ignored.

## [0.7.0] - 2026-12-15

Released as `v0.7.0`.

### Changed

- **Breaking:** `Schema` creates `dead_letter_pending` in the `CREATE TABLE` statement instead of adding it with `ALTER TABLE`. Until 1.0 there are no upgrade paths between versions, so recreate queue tables made by an earlier version.

## [0.6.0] - 2026-12-15

Released as `v0.6.0`.

- Migrate dead_letter_pending before deploying binaries and configure Receiver.Token. Neutralize platform-specific markup, preserve complete escape units and warn when omitting invalid links.

- Require Alertmanager authentication by default, escape bot Markdown, restrict links and persist failed dead-letter handoffs separately from webhook delivery. Apply the updated queue schema before upgrading.

## [0.5.0] - 2026-12-15

Released as `v0.5.0`.

### Added

- Package `bot` sends alerts to chat bots through hail. `Alert` carries a title, text, severity (`Info`, `Warning`, `Critical`), resolved flag, fields, link, time and data; `Render` and `Event` render it as Standard Webhooks JSON, a Feishu (and Lark) interactive card with a header colored by severity, WeCom or DingTalk markdown, or Slack Block Kit with a plain text fallback, cut to the bots' limits. `Endpoint` turns a bot's URL and secret into a `hail.Endpoint`; `Sender` signs Feishu and DingTalk requests at the time of each attempt and fails a 200 whose body carries a bot's error code (`Accept`, `CodeError`), so that hail retries it. `SignFeishu`, `SignDingTalk`, `ParseFormat`, `ParseSeverity` and `Redact`, which shows only a webhook URL's host, are exported too. Moved from weir and extended.
- Package `alertmanager` receives Prometheus Alertmanager webhooks (version 4): `Receiver` is an `http.Handler`, with an optional bearer token, that maps each notification, or each alert with `Split`, to a `bot.Alert` and enqueues it for its targets, keyed by group. `Parse`, `Group` and `Single` are exported for handlers of your own.

## [0.4.0] - 2026-12-15

Released as `v0.4.0`.

### Added

- `QueueConfig.Inject` writes fields of the context of `Enqueue`, such as a trace context, into the headers stored with each event, under the event's own `Headers`, and `DispatcherConfig.Extract` turns them back into the context of each attempt, given to `Send`, `Middleware`, the logger, `OnOutcome`, `DeadLetter` and `Gone`. Both take a `map[string]string`, as an OpenTelemetry propagator does through `propagation.MapCarrier`, so that a delivery continues the trace of the request that enqueued it. The events table is unchanged: the headers go in its `headers` column, as before.

## [0.3.0] - 2026-12-15

Released as `v0.3.0`.

### Changed

- `ParseSecret` refused only an empty secret, so a typo such as `nope` became a three-byte signing key. It now refuses a secret that decodes to fewer than `MinSecretLen`, 16, bytes with an error matching the new `ErrSecretTooShort` (code `HAIL_SECRET_TOO_SHORT`). The secrets `NewSecret` makes, 32 bytes, and the 24 to 64 bytes Standard Webhooks asks for are unaffected; a configuration holding a shorter secret fails to load until it is replaced.

## [0.2.0] - 2026-12-14

Released as `v0.2.0`.

### Added

- `Sender.Accept` is asked about every 2xx answer, with the start of its body, and can fail the attempt, for receivers such as chat bot webhooks that report a refusal in the body of a 200. The error is wrapped and retried like any other failure.

## [0.1.0] - 2026-12-14

Released as `v0.1.0`.

### Added

- `Sign`, `SetHeaders`, `Verify` and `Verifier` sign and check webhooks as Standard Webhooks describes: `webhook-id`, `webhook-timestamp` and a `webhook-signature` of `v1` HMAC-SHA256 signatures, one per secret for rotation, compared in constant time, with a timestamp tolerance (`DefaultTolerance`, 5 minutes). `Verifier.VerifyRequest` reads a bounded body and leaves it readable again. `Secret` is serialized as `whsec_` and base64 (`NewSecret`, `ParseSecret`, `Encode`) and masked by `String` and `LogValue`. Tested against the reference libraries' vectors.
- `Queue` keeps events in a PostgreSQL table through `database/sql` (`Schema`, `CreateTables`, configurable table name). `Enqueue` writes in the caller's `*sql.Tx`, the one `QueueConfig.TxOf` finds in the context, or its own, locks each tenant's key until the transaction ends so that a key's events are sent in commit order, and asks `QueueConfig.Accept` about each event. `Purge` drops a tenant's events.
- `Dispatcher` delivers the queue's events to the `Endpoint` a `Resolver` finds per tenant: tenants side by side under leases that let any number of dispatchers share a queue, up to `InFlight` events of a tenant at a time and one per key, exponential backoff (`resil.Retry`) up to `Lifetime`, `Retry-After`, growing rest for a tenant that accepts nothing, `Endpoint.Types` filtering, `DeadLetter`, `Gone` and `OnOutcome` hooks, `Middleware`, `Sweep` of stale events, and `srv` endpoint semantics with graceful `Shutdown` and forced `Close`.
- `Sender` posts signed deliveries with a timeout, a bounded read of the answer and a `*StatusError` for anything but 2xx. Its default client refuses internal addresses with `trans.Guard` and follows no redirect.

### Dependencies

- Requires `trans` v0.5.0, for `Guard`, and `resil` v0.5.0.
