package hail

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/luminyra/resil"
)

// The defaults of a DispatcherConfig.
const (
	// DefaultInterval is the time between looks for work.
	DefaultInterval = time.Second
	// DefaultLifetime is how old an event that still fails is given up.
	DefaultLifetime = 72 * time.Hour
	// DefaultInFlight is how many of a tenant's events are sent at a time.
	DefaultInFlight = 8
	// DefaultTenants is how many tenants one dispatcher sends to at a time.
	DefaultTenants = 256
	// DefaultRetryDelay is the wait before the first retry, which doubles
	// with each attempt up to DefaultMaxRetryDelay.
	DefaultRetryDelay = 5 * time.Second
	// DefaultMaxRetryDelay caps the wait between attempts.
	DefaultMaxRetryDelay = time.Hour
)

const (
	// recordTimeout bounds the recording of an outcome, which happens even
	// when the dispatcher is stopping, so that an accepted event is not sent
	// again.
	recordTimeout = 5 * time.Second
	// roundSlack is the part of a round left for looking up the events and
	// the endpoint around the attempts, and the part of a lease left after
	// a round for recording what came of it.
	roundSlack = 2 * recordTimeout
	// staleGrace is how long past its lifetime an event may still wait for
	// the attempt that gives it up, before Sweep drops it without one.
	staleGrace = 24 * time.Hour
)

// DispatcherConfig says how and when events are tried. The zero value is
// what README.md describes.
type DispatcherConfig struct {
	// Interval is the time between looks for work. Zero means
	// DefaultInterval.
	Interval time.Duration
	// Retry is the wait before a failed event is tried again, from its
	// Delay, MaxDelay, Multiplier and Jitter; zero fields mean
	// DefaultRetryDelay, DefaultMaxRetryDelay and a multiplier of 2.
	// Attempts are bounded by Lifetime rather than by Retry.Attempts. A
	// tenant whose endpoint accepts nothing of a round is left alone for as
	// long, growing with each such round in a row.
	Retry resil.Retry
	// Lifetime is how old an event that still fails is given up, after one
	// last attempt. Zero means DefaultLifetime.
	Lifetime time.Duration
	// InFlight is how many of a tenant's events are sent at a time, each of
	// a different key. Zero means DefaultInFlight.
	InFlight int
	// Tenants is how many tenants this dispatcher sends to at a time. Zero
	// means DefaultTenants.
	Tenants int
	// Timeout bounds each attempt. Zero means DefaultTimeout. A tenant's
	// lease is derived from it.
	Timeout time.Duration
	// Send makes each attempt. Nil means the Send method of a zero Sender.
	Send Handler
	// Middleware wraps Send, the first outermost.
	Middleware []Middleware
	// Extract, when set, turns the headers stored with an event, such as
	// those QueueConfig.Inject added, back into the context of its attempt,
	// as an OpenTelemetry propagator does from a propagation.MapCarrier.
	// The context it returns, which must derive from ctx, is the one given
	// to Send and Middleware, the logger, OnOutcome, DeadLetter and Gone.
	Extract func(ctx context.Context, headers map[string]string) context.Context
	// Logger logs failures and dropped events, never their payload. Nil
	// means slog.Default().
	Logger *slog.Logger
	// OnOutcome, when set, is told of each event handled, once what came of
	// it is recorded.
	OnOutcome func(ctx context.Context, o Outcome)
	// DeadLetter, when set, is given each event given up, with the error of
	// its last attempt, before it is dropped. An event it fails to take is
	// kept and given to it again.
	DeadLetter func(ctx context.Context, e Event, err error) error
	// Gone, when set, is told of an endpoint that answered 410 Gone, which
	// Standard Webhooks takes as a request to stop sending. Disable the
	// endpoint, so that the Resolver reports ErrNoEndpoint for the tenant;
	// until then the event is tried again like any failure.
	Gone func(ctx context.Context, tenant string, ep Endpoint)
}

// Dispatcher delivers the events of a Queue. Those of different tenants go
// side by side, so that a slow or failing endpoint delays no one else's, and
// those of one tenant's keys too, each key's in order. Any number of
// dispatchers, in any number of processes, may share a queue: one at a time
// sends a tenant's, under a lease that it renews before each round.
//
// Start, Wait, Shutdown and Close make it a github.com/luminyra/srv
// Endpoint.
type Dispatcher struct {
	store    store
	resolver Resolver
	cfg      DispatcherConfig
	send     Handler
	round    time.Duration
	lease    time.Duration
	slots    chan struct{}

	mu       sync.Mutex
	started  bool
	stopLoop context.CancelFunc
	stopWork context.CancelFunc
	running  sync.WaitGroup
	stopped  chan struct{}
}

// NewDispatcher delivers the events of queue to the endpoints resolver
// finds.
func NewDispatcher(queue *Queue, resolver Resolver, cfg DispatcherConfig) (*Dispatcher, error) {
	if queue == nil {
		return nil, errors.New("hail: nil queue")
	}
	return newDispatcher(queue, resolver, cfg)
}

func newDispatcher(s store, resolver Resolver, cfg DispatcherConfig) (*Dispatcher, error) {
	if resolver == nil {
		return nil, errors.New("hail: nil resolver")
	}
	if err := cfg.Retry.Validate(); err != nil {
		return nil, fmt.Errorf("hail: %w", err)
	}
	if cfg.Interval < 0 || cfg.Lifetime < 0 || cfg.InFlight < 0 || cfg.Tenants < 0 || cfg.Timeout < 0 {
		return nil, errors.New("hail: negative dispatcher setting")
	}
	cfg.Interval = cmp.Or(cfg.Interval, DefaultInterval)
	cfg.Lifetime = cmp.Or(cfg.Lifetime, DefaultLifetime)
	cfg.InFlight = cmp.Or(cfg.InFlight, DefaultInFlight)
	cfg.Tenants = cmp.Or(cfg.Tenants, DefaultTenants)
	cfg.Timeout = cmp.Or(cfg.Timeout, DefaultTimeout)
	cfg.Retry.Delay = cmp.Or(cfg.Retry.Delay, DefaultRetryDelay)
	cfg.Retry.MaxDelay = cmp.Or(cfg.Retry.MaxDelay, DefaultMaxRetryDelay)
	cfg.Retry.Multiplier = cmp.Or(cfg.Retry.Multiplier, 2)
	cfg.Logger = cmp.Or(cfg.Logger, slog.Default())
	send := cfg.Send
	if send == nil {
		send = (&Sender{Timeout: cfg.Timeout}).Send
	}
	for _, m := range slices.Backward(cfg.Middleware) {
		send = m(send)
	}
	// A round outlasts an attempt, and a lease a round and the recording
	// of its outcomes, so that nothing is sent or recorded once another
	// dispatcher may have taken the tenant over.
	round := cfg.Timeout + roundSlack
	return &Dispatcher{
		store: s, resolver: resolver, cfg: cfg, send: send,
		round: round, lease: round + roundSlack,
		slots: make(chan struct{}, cfg.Tenants), stopped: make(chan struct{}),
	}, nil
}

// Start delivers in the background until Shutdown or Close. It fails if the
// dispatcher was started before.
func (d *Dispatcher) Start(ctx context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.started {
		return errors.New("hail: dispatcher already started")
	}
	d.started = true
	work, stopWork := context.WithCancel(context.WithoutCancel(ctx))
	loop, stopLoop := context.WithCancel(work)
	d.stopWork, d.stopLoop = stopWork, stopLoop
	d.running.Go(func() {
		tick := time.NewTicker(d.cfg.Interval)
		defer tick.Stop()
		for {
			if err := d.dispatch(loop, work); err != nil && loop.Err() == nil {
				d.cfg.Logger.ErrorContext(loop, "cannot look for webhooks", slog.String("error", err.Error()))
			}
			select {
			case <-loop.Done():
				return
			case <-tick.C:
			}
		}
	})
	go func() {
		d.running.Wait()
		close(d.stopped)
	}()
	return nil
}

// Wait blocks until the dispatcher has stopped, and returns nil. It returns
// at once for a dispatcher never started.
func (d *Dispatcher) Wait() error {
	d.mu.Lock()
	started := d.started
	d.mu.Unlock()
	if started {
		<-d.stopped
	}
	return nil
}

// Shutdown starts no more rounds and waits for the attempts under way to
// end, and for what came of them to be recorded. If ctx ends first, it
// abandons the attempts, which do not count and are made again later, and
// returns ctx's error; Wait then returns once the rest is recorded.
func (d *Dispatcher) Shutdown(ctx context.Context) error {
	d.mu.Lock()
	started := d.started
	d.mu.Unlock()
	if !started {
		return nil
	}
	d.stopLoop()
	select {
	case <-d.stopped:
		return nil
	case <-ctx.Done():
		d.stopWork()
		return ctx.Err()
	}
}

// Close abandons the attempts under way at once, which do not count and are
// made again later, and waits for the rest to be recorded. An endpoint
// being slow does not delay it.
func (d *Dispatcher) Close() error {
	d.mu.Lock()
	started := d.started
	d.mu.Unlock()
	if !started {
		return nil
	}
	d.stopLoop()
	d.stopWork()
	<-d.stopped
	return nil
}

// Sweep drops the events a day past their lifetime, which only a backlog too
// long to work through leaves behind, so that it does not grow without
// limit, and the leases that ran out as long ago. Run it now and then, such
// as hourly with github.com/luminyra/tick.
func (d *Dispatcher) Sweep(ctx context.Context) error {
	n, err := d.store.expire(ctx, d.cfg.Lifetime+staleGrace)
	if n > 0 {
		d.cfg.Logger.ErrorContext(ctx, "webhooks not delivered and dropped", slog.Int64("count", n))
	}
	if err != nil {
		return fmt.Errorf("hail: sweep: %w", err)
	}
	return nil
}

// dispatch sets to work on as many tenants as there are free slots for,
// among those that have events due and no one sending them.
func (d *Dispatcher) dispatch(loop, work context.Context) error {
	free := cap(d.slots) - len(d.slots)
	if free == 0 {
		return nil
	}
	tenants, err := d.store.waiting(loop, free)
	if err != nil {
		return err
	}
	for _, tenant := range tenants {
		owner := uuid.NewV7().String()
		strikes, claimed, err := d.store.claim(loop, tenant, owner, d.lease)
		if err != nil {
			return err
		}
		if claimed {
			d.slots <- struct{}{}
			d.running.Go(func() {
				defer func() { <-d.slots }()
				d.drain(loop, work, tenant, owner, strikes)
			})
		}
	}
	return nil
}

// drain sends a tenant's events, a round at a time, until none is due, the
// endpoint fails or asks to slow down, or the dispatcher stops.
func (d *Dispatcher) drain(loop, work context.Context, tenant, owner string, strikes int) {
	var r roundResult
	defer func() {
		// A round cut short by stopping says nothing of the endpoint.
		if work.Err() != nil {
			r.rest = 0
		}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(work), recordTimeout)
		defer cancel()
		if err := d.store.release(ctx, tenant, owner, r.rest, r.strike); err != nil {
			d.failed(ctx, tenant, err)
		}
	}()
	for r.more = true; r.more && loop.Err() == nil; {
		r = d.runRound(work, tenant, owner, strikes)
		d.failed(work, tenant, r.err)
	}
}

// roundResult says whether to go on after a round, and if not, how long to
// leave the tenant alone, and whether the endpoint accepted nothing.
type roundResult struct {
	more   bool
	rest   time.Duration
	strike bool
	err    error
}

// runRound sends the events due now, one of each key.
func (d *Dispatcher) runRound(work context.Context, tenant, owner string, strikes int) roundResult {
	ctx, cancel := context.WithTimeout(work, d.round)
	defer cancel()
	held, err := d.store.hold(ctx, tenant, owner, d.lease)
	if err != nil || !held {
		return roundResult{err: err}
	}
	due, err := d.store.due(ctx, tenant, d.cfg.InFlight, d.cfg.Lifetime)
	if err != nil || len(due) == 0 {
		return roundResult{err: err}
	}
	ep, err := d.resolver.Resolve(ctx, tenant)
	if errors.Is(err, ErrNoEndpoint) || err == nil && ep.URL == "" {
		return d.discard(ctx, due)
	}
	if err != nil {
		if ctx.Err() != nil {
			return roundResult{}
		}
		return roundResult{rest: d.cfg.Retry.Delay, err: fmt.Errorf("resolve endpoint: %w", err)}
	}
	var delivered, failed, settled atomic.Int32
	var hint atomic.Int64
	errs := make([]error, len(due))
	var sends sync.WaitGroup
	for i, w := range due {
		sends.Go(func() {
			a := d.attempt(ctx, ep, w)
			if a.delivered {
				delivered.Add(1)
			}
			if a.failed {
				failed.Add(1)
			}
			if a.settled {
				settled.Add(1)
			}
			for old := hint.Load(); int64(a.hint) > old && !hint.CompareAndSwap(old, int64(a.hint)); old = hint.Load() {
			}
			errs[i] = a.broken
		})
	}
	sends.Wait()
	rest := time.Duration(hint.Load())
	switch {
	// An event whose outcome is not recorded stays due, and would be sent
	// again at once if the rounds went on.
	case errors.Join(errs...) != nil:
		return roundResult{rest: max(rest, d.cfg.Retry.Delay), err: errors.Join(errs...)}
	case delivered.Load() == 0 && failed.Load() > 0:
		return roundResult{rest: max(rest, d.cfg.Retry.Backoff(strikes+1)), strike: true}
	case rest > 0:
		return roundResult{rest: rest}
	case settled.Load() == 0:
		// Every attempt was cut short, by stopping or by the end of the
		// round.
		return roundResult{rest: d.cfg.Retry.Delay}
	}
	return roundResult{more: true}
}

// discard drops events whose tenant has no endpoint.
func (d *Dispatcher) discard(ctx context.Context, due []queued) roundResult {
	record, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
	defer cancel()
	for _, w := range due {
		if err := d.store.remove(record, w.seq); err != nil {
			return roundResult{rest: d.cfg.Retry.Delay, err: err}
		}
		d.observe(record, Outcome{Event: w.event, Result: Discarded})
	}
	return roundResult{more: true}
}

// attempted is what came of an attempt at an event.
type attempted struct {
	// delivered is an event accepted.
	delivered bool
	// failed is an attempt made that failed.
	failed bool
	// settled is an event whose outcome is recorded.
	settled bool
	// hint is how long the endpoint asked to be left alone.
	hint time.Duration
	// broken is what kept the outcome from being recorded.
	broken error
}

// attempt makes one attempt at w and records what came of it.
func (d *Dispatcher) attempt(ctx context.Context, ep Endpoint, w queued) attempted {
	if d.cfg.Extract != nil {
		ctx = d.cfg.Extract(ctx, w.event.Headers)
	}
	record, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
	defer cancel()
	attrs := []any{slog.String("tenant", w.event.Tenant), slog.String("webhook_id", w.event.ID)}
	if !w.pending && !ep.Accepts(w.event.Type) {
		if err := d.store.remove(record, w.seq); err != nil {
			return attempted{broken: err}
		}
		d.observe(record, Outcome{Event: w.event, Result: Filtered})
		return attempted{settled: true}
	}
	n := w.attempts + 1
	attrs = append(attrs, slog.Int("attempt", n))
	start := time.Now()
	var err error
	if w.pending {
		err = errors.New(w.lastError)
	} else {
		call, stop := context.WithTimeout(ctx, d.cfg.Timeout)
		err = d.send(call, Delivery{Event: w.event, Endpoint: ep, Attempt: n})
		stop()
	}
	took := time.Since(start)
	// Stopping, or the end of the round, cut the attempt short, which
	// therefore does not count.
	if err != nil && ctx.Err() != nil {
		return attempted{}
	}
	if err == nil {
		if err := d.store.remove(record, w.seq); err != nil {
			return attempted{delivered: true, broken: err}
		}
		d.cfg.Logger.DebugContext(ctx, "webhook delivered", attrs...)
		d.observe(record, Outcome{Event: w.event, Result: Delivered, Attempt: n, Duration: took})
		return attempted{delivered: true, settled: true}
	}
	var hint time.Duration
	if status, ok := errors.AsType[*StatusError](err); ok {
		if status.Gone() && d.cfg.Gone != nil {
			d.cfg.Gone(record, w.event.Tenant, ep)
		}
		if status.Throttled() {
			hint = min(cmp.Or(status.RetryAfter, d.cfg.Retry.Delay), d.cfg.Retry.MaxDelay)
		}
	}
	attrs = append(attrs, slog.String("error", err.Error()))
	if w.pending || w.expired || resil.IsStop(err) {
		if d.cfg.DeadLetter != nil {
			if dlErr := d.cfg.DeadLetter(record, w.event, err); dlErr != nil {
				w.pending = true
				saveErr := d.store.postpone(record, w, d.cfg.Retry.Backoff(n), err.Error())
				return attempted{failed: true, hint: hint, broken: errors.Join(fmt.Errorf("dead letter: %w", dlErr), saveErr)}
			}
		}
		if rmErr := d.store.remove(record, w.seq); rmErr != nil {
			return attempted{failed: true, hint: hint, broken: rmErr}
		}
		d.cfg.Logger.ErrorContext(ctx, "webhook not delivered and dropped", attrs...)
		d.observe(record, Outcome{Event: w.event, Result: Expired, Attempt: n, Err: err, Duration: took})
		return attempted{failed: true, settled: true, hint: hint}
	}
	wait := max(d.cfg.Retry.Backoff(n), hint)
	if pErr := d.store.postpone(record, w, wait, err.Error()); pErr != nil {
		return attempted{failed: true, hint: hint, broken: pErr}
	}
	d.cfg.Logger.WarnContext(ctx, "webhook not accepted", attrs...)
	d.observe(record, Outcome{Event: w.event, Result: Failed, Attempt: n, Err: err, Retry: wait, Duration: took})
	return attempted{failed: true, settled: true, hint: hint}
}

func (d *Dispatcher) observe(ctx context.Context, o Outcome) {
	if d.cfg.OnOutcome != nil {
		d.cfg.OnOutcome(ctx, o)
	}
}

// failed logs a failure of the queue, unless there is none or the dispatcher
// is stopping.
func (d *Dispatcher) failed(ctx context.Context, tenant string, err error) {
	if err != nil && ctx.Err() == nil {
		d.cfg.Logger.ErrorContext(ctx, "cannot send webhooks", slog.String("tenant", tenant), slog.String("error", err.Error()))
	}
}
