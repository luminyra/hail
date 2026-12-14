package hail

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"
)

// Event is one webhook to deliver.
type Event struct {
	// ID identifies the event to its receiver, as the webhook-id header,
	// and stays the same on every attempt, so that a receiver can drop one
	// it has handled. Enqueue sets a UUIDv7 when it is empty.
	ID string
	// Tenant names whose endpoint the event goes to, such as an app or a
	// bot. Each tenant's events are delivered apart from the others', so
	// that a slow or failing endpoint delays no one else. It must not be
	// empty.
	Tenant string
	// Key orders the events of a tenant, such as a user's ID: those of one
	// key are delivered one at a time in the order they were committed, and
	// a retry holds back the later ones. Events without a key are not
	// ordered.
	Key string
	// Type is the event type, such as user.created, which Endpoint.Types
	// filters on. It is not sent unless the payload carries it.
	Type string
	// Payload is the request body, sent as it is.
	Payload []byte
	// Headers is metadata kept with the event and given to Middleware, such
	// as a trace context to continue during delivery. It is not sent.
	Headers map[string]string
	// CreatedAt is when the event was enqueued, by the database's clock. It
	// is set on the events a Dispatcher delivers.
	CreatedAt time.Time
}

// Endpoint is where a tenant's events go.
type Endpoint struct {
	// URL is posted to. An empty URL is no endpoint.
	URL string
	// Secrets sign each request, every one of them, so that receivers can
	// move from an old secret to a new one without missing a webhook.
	Secrets []Secret
	// Types, when not empty, lists the event types the endpoint takes: an
	// exact type, or a prefix ending in "*", such as "user.*". Others are
	// dropped as Filtered.
	Types []string
	// Header holds extra request headers, such as an authorization the
	// receiver asked for. It cannot replace the webhook headers.
	Header http.Header
}

// Accepts reports whether the endpoint takes events of type t.
func (e Endpoint) Accepts(t string) bool {
	if len(e.Types) == 0 {
		return true
	}
	for _, want := range e.Types {
		if prefix, ok := strings.CutSuffix(want, "*"); ok && strings.HasPrefix(t, prefix) || want == t {
			return true
		}
	}
	return false
}

// ErrNoEndpoint is returned by a Resolver for a tenant that has no endpoint,
// or is gone. Its events are then dropped as Discarded.
var ErrNoEndpoint = errors.New("hail: no endpoint")

// Resolver finds where a tenant's events go. A Dispatcher asks it once per
// round of a tenant's deliveries, so that a changed URL or secret applies to
// the next attempt. Any error but ErrNoEndpoint keeps the events, without
// counting an attempt, for a later round.
type Resolver interface {
	Resolve(ctx context.Context, tenant string) (Endpoint, error)
}

// ResolverFunc is a function that is a Resolver.
type ResolverFunc func(ctx context.Context, tenant string) (Endpoint, error)

// Resolve calls f.
func (f ResolverFunc) Resolve(ctx context.Context, tenant string) (Endpoint, error) {
	return f(ctx, tenant)
}

// Delivery is one attempt at an event.
type Delivery struct {
	Event    Event
	Endpoint Endpoint
	// Attempt counts the attempts at the event, this one included, from 1.
	Attempt int
}

// Handler makes one attempt at a delivery. A nil error is an acceptance. A
// *StatusError reports the receiver's answer; any other error is a failure
// too, but an error marked with resil.Stop gives the event up at once.
type Handler func(ctx context.Context, d Delivery) error

// Middleware wraps a Handler, such as to trace or meter deliveries.
type Middleware func(Handler) Handler

// Result is what came of an attempt.
type Result int

const (
	// Delivered is an event the endpoint accepted.
	Delivered Result = iota + 1
	// Failed is an attempt that failed and will be made again.
	Failed
	// Expired is an event given up: it failed past its lifetime, or its
	// handler marked the failure with resil.Stop. It goes to
	// DispatcherConfig.DeadLetter.
	Expired
	// Discarded is an event whose tenant has no endpoint.
	Discarded
	// Filtered is an event of a type the endpoint does not take.
	Filtered
)

var resultNames = [...]string{"", "delivered", "failed", "expired", "discarded", "filtered"}

// String returns the result's name in lower case.
func (r Result) String() string {
	if r < Delivered || r > Filtered {
		return "unknown"
	}
	return resultNames[r]
}

// Outcome reports one event handled by a Dispatcher.
type Outcome struct {
	Event  Event
	Result Result
	// Attempt counts the attempts at the event, this one included. It is
	// zero for an event that was not tried.
	Attempt int
	// Err is why the attempt failed.
	Err error
	// Retry is the wait before the next attempt of a Failed event.
	Retry time.Duration
	// Duration is how long the attempt took.
	Duration time.Duration
}
