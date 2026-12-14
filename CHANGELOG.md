# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `Sign`, `SetHeaders`, `Verify` and `Verifier` sign and check webhooks as Standard Webhooks describes: `webhook-id`, `webhook-timestamp` and a `webhook-signature` of `v1` HMAC-SHA256 signatures, one per secret for rotation, compared in constant time, with a timestamp tolerance (`DefaultTolerance`, 5 minutes). `Verifier.VerifyRequest` reads a bounded body and leaves it readable again. `Secret` is serialized as `whsec_` and base64 (`NewSecret`, `ParseSecret`, `Encode`) and masked by `String` and `LogValue`. Tested against the reference libraries' vectors.
- `Queue` keeps events in a PostgreSQL table through `database/sql` (`Schema`, `CreateTables`, configurable table name). `Enqueue` writes in the caller's `*sql.Tx`, the one `QueueConfig.TxOf` finds in the context, or its own, locks each tenant's key until the transaction ends so that a key's events are sent in commit order, and asks `QueueConfig.Accept` about each event. `Purge` drops a tenant's events.
- `Dispatcher` delivers the queue's events to the `Endpoint` a `Resolver` finds per tenant: tenants side by side under leases that let any number of dispatchers share a queue, up to `InFlight` events of a tenant at a time and one per key, exponential backoff (`resil.Retry`) up to `Lifetime`, `Retry-After`, growing rest for a tenant that accepts nothing, `Endpoint.Types` filtering, `DeadLetter`, `Gone` and `OnOutcome` hooks, `Middleware`, `Sweep` of stale events, and `srv` endpoint semantics with graceful `Shutdown` and forced `Close`.
- `Sender` posts signed deliveries with a timeout, a bounded read of the answer and a `*StatusError` for anything but 2xx. Its default client refuses internal addresses with `trans.Guard` and follows no redirect.

### Dependencies

- `github.com/luminyra/trans`: `Guard` is not in a release yet; `go.mod` names `v0.4.0` and the workspace provides the newer code, and the integration module replaces `trans` and `veto` with the sibling checkouts. Require the `trans` release that has `Guard` before tagging hail.
