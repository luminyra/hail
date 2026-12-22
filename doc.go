// Package hail delivers webhooks: it calls out to someone when something
// happens.
//
// # Signing
//
// Requests are signed as Standard Webhooks (https://www.standardwebhooks.com)
// describes: a webhook-id, a webhook-timestamp and a webhook-signature of
// v1 HMAC-SHA256 signatures, one per [Secret], so that a secret rotates
// without a missed delivery. [Sign] and [SetHeaders] sign on the sending
// side; [Verify] and [Verifier] check on the receiving side, including the
// timestamp's tolerance. A [Receiver] is the whole HTTP handler of a webhook
// URL.
//
// # Delivery
//
// A [Queue] keeps [Event] values in a PostgreSQL table through database/sql,
// enqueued in the transaction that makes the change they tell of. A
// [Dispatcher] delivers them to the [Endpoint] a [Resolver] finds for each
// tenant, with a [Sender] or any [Handler]:
//
//   - Each tenant's events are sent apart from the others', so that a slow
//     or failing endpoint delays no one else. Any number of dispatchers may
//     share a queue; a lease lets one at a time send a tenant's.
//   - The events of one key within a tenant, such as a user's, arrive one at
//     a time and in order; a retry holds back the later ones.
//   - A failed event is tried again after an exponential backoff until it
//     reaches its lifetime, then given up to a dead-letter hook. A tenant
//     whose endpoint accepts nothing is left alone for longer each round.
//   - Stopping abandons attempts under way, which do not count.
//
// Delivery is at least once: a receiver drops a repeated webhook-id.
package hail
