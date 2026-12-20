package hail

import (
	"bytes"
	"cmp"
	"context"
	"database/sql/driver"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/resil"
	"github.com/luminyra/trans/client"
)

// syncBuffer is a bytes.Buffer the dispatcher may write while a test reads.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// recorder handles deliveries as answer says and records those accepted.
type recorder struct {
	mu       sync.Mutex
	accepted []string
	calls    atomic.Int32
	answer   func(ctx context.Context, d Delivery) error
}

func (r *recorder) send(ctx context.Context, d Delivery) error {
	r.calls.Add(1)
	var err error
	if r.answer != nil {
		err = r.answer(ctx, d)
	}
	if err == nil {
		r.mu.Lock()
		r.accepted = append(r.accepted, string(d.Event.Payload))
		r.mu.Unlock()
	}
	return err
}

func (r *recorder) got() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.accepted)
}

// outcomes collects what a dispatcher reports.
type outcomes struct {
	mu   sync.Mutex
	list []Outcome
}

func (o *outcomes) add(_ context.Context, out Outcome) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.list = append(o.list, out)
}

func (o *outcomes) of(r Result) []Outcome {
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []Outcome
	for _, x := range o.list {
		if x.Result == r {
			out = append(out, x)
		}
	}
	return out
}

type harness struct {
	t     *testing.T
	store *memStore
	rec   *recorder
	out   *outcomes
	logs  *syncBuffer
	ep    Endpoint
	epErr error
}

func newHarness(t *testing.T) *harness {
	return &harness{t: t, store: newMemStore(), rec: &recorder{}, out: &outcomes{}, logs: &syncBuffer{},
		ep: Endpoint{URL: "https://example.test/hooks", Secrets: []Secret{NewSecret()}}}
}

func (h *harness) Resolve(context.Context, string) (Endpoint, error) { return h.ep, h.epErr }

func (h *harness) config(cfg DispatcherConfig) DispatcherConfig {
	cfg.Interval = cmp.Or(cfg.Interval, 5*time.Millisecond)
	if cfg.Retry.Delay == 0 {
		cfg.Retry.Delay, cfg.Retry.MaxDelay = time.Millisecond, 2*time.Millisecond
	}
	if cfg.Send == nil {
		cfg.Send = h.rec.send
	}
	cfg.OnOutcome = h.out.add
	cfg.Logger = slog.New(slog.NewTextHandler(h.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return cfg
}

func (h *harness) dispatcher(cfg DispatcherConfig) *Dispatcher {
	h.t.Helper()
	d, err := newDispatcher(h.store, h, h.config(cfg))
	if err != nil {
		h.t.Fatal(err)
	}
	return d
}

func (h *harness) start(cfg DispatcherConfig) *Dispatcher {
	h.t.Helper()
	d := h.dispatcher(cfg)
	if err := d.Start(h.t.Context()); err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() { _ = d.Close() })
	return d
}

func eventually(t *testing.T, what string, done func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !done(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("waited in vain for %s", what)
		}
	}
}

func ev(tenant, key, payload string) Event {
	return Event{ID: payload, Tenant: tenant, Key: key, Payload: []byte(payload)}
}

func TestDispatcherDelivers(t *testing.T) {
	h := newHarness(t)
	h.store.add(ev("a", "ada", "a1"), ev("b", "", "b1"), ev("a", "bob", "a2"))
	h.start(DispatcherConfig{})
	eventually(t, "every delivery", func() bool { return len(h.out.of(Delivered)) == 3 })
	eventually(t, "the leases to go", func() bool {
		_, a := h.store.lease("a")
		_, b := h.store.lease("b")
		return !a && !b
	})
	if len(h.store.snapshot()) != 0 {
		t.Fatal("events kept")
	}
	o := h.out.of(Delivered)[0]
	if o.Attempt != 1 || o.Err != nil || o.Event.CreatedAt.IsZero() {
		t.Fatalf("%+v", o)
	}
}

func TestDispatcherKeepsKeyOrderThroughRetries(t *testing.T) {
	h := newHarness(t)
	var refusals atomic.Int32
	refusals.Store(3)
	h.rec.answer = func(_ context.Context, d Delivery) error {
		if string(d.Event.Payload) == "ada 1" && refusals.Add(-1) >= 0 {
			return errors.New("not now")
		}
		return nil
	}
	h.store.add(ev("t", "ada", "ada 1"), ev("t", "ada", "ada 2"), ev("t", "bob", "bob 1"))
	h.start(DispatcherConfig{})
	eventually(t, "all three", func() bool { return len(h.rec.got()) == 3 })
	got := h.rec.got()
	if slices.Index(got, "ada 1") > slices.Index(got, "ada 2") {
		t.Fatalf("out of order: %v", got)
	}
	failed := h.out.of(Failed)
	if len(failed) != 3 || failed[2].Attempt != 3 || failed[0].Retry <= 0 || failed[0].Err == nil {
		t.Fatalf("%+v", failed)
	}
	if d := h.out.of(Delivered); d[len(d)-1].Event.ID != "ada 2" && d[len(d)-2].Event.ID != "ada 1" {
		t.Fatalf("%+v", d)
	}
}

// An endpoint that accepts nothing of a round is left alone, for longer each
// round in a row, and the events not tried keep their attempts.
func TestDispatcherLeavesAFailingEndpointAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.rec.answer = func(context.Context, Delivery) error { return &StatusError{Code: 500} }
		for range 20 {
			h.store.add(ev("t", "", "x"))
		}
		h.start(DispatcherConfig{InFlight: 4, Retry: resil.Retry{Delay: time.Hour}})
		eventually(t, "a round", func() bool { return len(h.out.of(Failed)) == 4 })
		eventually(t, "the strike", func() bool { l, _ := h.store.lease("t"); return l.strikes == 1 })
		time.Sleep(30 * time.Millisecond)
		synctest.Wait()
		if n := h.rec.calls.Load(); n != 4 {
			t.Fatalf("%d attempts", n)
		}
		l, _ := h.store.lease("t")
		if time.Until(l.expires) < 50*time.Minute {
			t.Fatalf("left alone until %v", l.expires)
		}
		tried := 0
		for _, e := range h.store.snapshot() {
			if e.attempts > 0 {
				tried++
				if e.lastErr != "hail: endpoint answered 500" || time.Until(e.due) < 50*time.Minute {
					t.Fatalf("%+v", e)
				}
			}
		}
		if tried != 4 || !strings.Contains(h.logs.String(), "webhook not accepted") {
			t.Fatalf("%d tried, logged %s", tried, h.logs.String())
		}
	})
}

func TestDispatcherStrikesGrow(t *testing.T) {
	h := newHarness(t)
	h.rec.answer = func(context.Context, Delivery) error { return errors.New("down") }
	h.store.add(ev("t", "ada", "x"))
	h.store.mu.Lock()
	h.store.leases["t"] = &memLease{owner: "old", strikes: 4}
	h.store.mu.Unlock()
	h.start(DispatcherConfig{Retry: resil.Retry{Delay: time.Minute, MaxDelay: time.Hour}})
	eventually(t, "the fifth strike", func() bool { l, _ := h.store.lease("t"); return l.strikes == 5 })
	l, _ := h.store.lease("t")
	// The fifth round in a row waits 2⁴ times the first.
	if rest := time.Until(l.expires); rest < 15*time.Minute || rest > 16*time.Minute {
		t.Fatalf("rest %v", rest)
	}
}

func TestDispatcherHonoursRetryAfter(t *testing.T) {
	h := newHarness(t)
	h.rec.answer = func(_ context.Context, d Delivery) error {
		if d.Event.Key == "slow" {
			return &StatusError{Code: http.StatusTooManyRequests, RetryAfter: time.Hour}
		}
		if d.Event.Key == "busy" {
			return &StatusError{Code: http.StatusServiceUnavailable}
		}
		return nil
	}
	h.store.add(ev("t", "slow", "1"), ev("t", "fine", "2"), ev("t", "busy", "3"))
	h.start(DispatcherConfig{Retry: resil.Retry{Delay: time.Minute, MaxDelay: 2 * time.Hour}})
	eventually(t, "the round", func() bool { return len(h.out.of(Failed)) == 2 && len(h.out.of(Delivered)) == 1 })
	eventually(t, "the rest", func() bool { l, _ := h.store.lease("t"); return time.Until(l.expires) > 50*time.Minute })
	l, _ := h.store.lease("t")
	if l.strikes != 0 {
		t.Fatal("a round that delivered was a strike")
	}
	for _, o := range h.out.of(Failed) {
		want := time.Hour
		if o.Event.Key == "busy" {
			want = time.Minute
		}
		if o.Retry != want {
			t.Fatalf("%s retries after %v", o.Event.Key, o.Retry)
		}
	}
}

func TestDispatcherGivesUpExpiredEvents(t *testing.T) {
	h := newHarness(t)
	var gone atomic.Int32
	var dead []string
	var mu sync.Mutex
	h.rec.answer = func(context.Context, Delivery) error { return &StatusError{Code: http.StatusGone} }
	h.store.add(Event{ID: "e1", Tenant: "t", Key: "ada", Payload: []byte("ada@example.test")})
	h.start(DispatcherConfig{
		Lifetime: time.Nanosecond,
		Gone: func(_ context.Context, tenant string, ep Endpoint) {
			if tenant == "t" && ep.URL != "" {
				gone.Add(1)
			}
		},
		DeadLetter: func(_ context.Context, e Event, err error) error {
			mu.Lock()
			defer mu.Unlock()
			dead = append(dead, string(e.Payload)+": "+err.Error())
			return nil
		},
	})
	eventually(t, "the drop", func() bool { return len(h.out.of(Expired)) == 1 })
	mu.Lock()
	defer mu.Unlock()
	if len(dead) != 1 || dead[0] != "ada@example.test: hail: endpoint answered 410" || gone.Load() != 1 {
		t.Fatalf("%v, gone %d", dead, gone.Load())
	}
	if out := h.logs.String(); !strings.Contains(out, "webhook not delivered and dropped") || strings.Contains(out, "ada@") {
		t.Fatalf("logged %s", out)
	}
}

func TestDispatcherStopErrorGivesUpAtOnce(t *testing.T) {
	h := newHarness(t)
	h.rec.answer = func(context.Context, Delivery) error { return resil.Stop(errors.New("never")) }
	h.store.add(ev("t", "", "x"))
	h.start(DispatcherConfig{})
	eventually(t, "the drop", func() bool { return len(h.out.of(Expired)) == 1 })
	if len(h.store.snapshot()) != 0 {
		t.Fatal("kept")
	}
}

// An event the dead-letter hook fails to take is kept and given to it again.
func TestDispatcherKeepsWhatTheDeadLetterHookRefuses(t *testing.T) {
	h := newHarness(t)
	h.rec.answer = func(context.Context, Delivery) error { return errors.New("down") }
	var calls atomic.Int32
	h.store.add(ev("t", "", "x"))
	h.start(DispatcherConfig{Lifetime: time.Nanosecond, DeadLetter: func(context.Context, Event, error) error {
		if calls.Add(1) == 1 {
			return errors.New("full")
		}
		return nil
	}})
	eventually(t, "the drop", func() bool { return len(h.out.of(Expired)) == 1 })
	if h.rec.calls.Load() != 1 {
		t.Error("resent expired webhook")
	}
	if calls.Load() != 2 || !strings.Contains(h.logs.String(), "dead letter: full") {
		t.Fatalf("%d calls, logged %s", calls.Load(), h.logs.String())
	}
}

func TestDispatcherDiscardsWithoutAnEndpoint(t *testing.T) {
	for name, set := range map[string]func(h *harness){
		"no endpoint": func(h *harness) { h.epErr = ErrNoEndpoint },
		"empty URL":   func(h *harness) { h.ep = Endpoint{} },
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			set(h)
			h.store.add(ev("t", "ada", "1"), ev("t", "ada", "2"))
			h.start(DispatcherConfig{})
			eventually(t, "the drops", func() bool { return len(h.out.of(Discarded)) == 2 })
			if h.rec.calls.Load() != 0 {
				t.Fatal("sent")
			}
		})
	}
}

func TestDispatcherFiltersTypes(t *testing.T) {
	h := newHarness(t)
	h.ep.Types = []string{"user.*", "session.ended"}
	h.store.add(Event{Tenant: "t", Type: "user.created", Payload: []byte("1")},
		Event{Tenant: "t", Type: "session.ended", Payload: []byte("2")},
		Event{Tenant: "t", Type: "session.started", Payload: []byte("3")})
	h.start(DispatcherConfig{})
	eventually(t, "all three", func() bool { return len(h.out.of(Delivered)) == 2 && len(h.out.of(Filtered)) == 1 })
	if f := h.out.of(Filtered)[0]; f.Event.Type != "session.started" || f.Attempt != 0 {
		t.Fatalf("%+v", f)
	}
}

// An event that could not be tried keeps its attempts and is not dropped,
// however old.
func TestDispatcherResolverFailureIsNoAttempt(t *testing.T) {
	h := newHarness(t)
	h.epErr = errors.New("database lost")
	h.store.add(ev("t", "ada", "x"))
	h.start(DispatcherConfig{Lifetime: time.Nanosecond, Retry: resil.Retry{Delay: time.Hour}})
	eventually(t, "the failure", func() bool { return strings.Contains(h.logs.String(), "database lost") })
	if e := h.store.snapshot()[0]; e.attempts != 0 || h.rec.calls.Load() != 0 {
		t.Fatalf("%+v", e)
	}
	eventually(t, "the rest", func() bool { l, _ := h.store.lease("t"); return time.Until(l.expires) > 50*time.Minute })
}

// An event that was accepted but cannot be forgotten is not sent again and
// again without pause.
func TestDispatcherDoesNotHammerOnUnrecordedOutcomes(t *testing.T) {
	for _, method := range []string{"remove", "postpone"} {
		t.Run(method, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				h.rec.answer = func(context.Context, Delivery) error {
					if method == "postpone" {
						return errors.New("down")
					}
					return nil
				}
				h.store.setFail(method, errors.New("refused"))
				h.store.add(ev("t", "ada", "x"))
				h.start(DispatcherConfig{Retry: resil.Retry{Delay: time.Hour}})
				eventually(t, "the attempt", func() bool { return h.rec.calls.Load() == 1 })
				time.Sleep(30 * time.Millisecond)
				synctest.Wait()
				if n := h.rec.calls.Load(); n != 1 {
					t.Fatalf("sent %d times", n)
				}
				eventually(t, "the log", func() bool { return strings.Contains(h.logs.String(), "cannot send webhooks") })
			})
		})
	}
}

func TestDispatcherDropFailures(t *testing.T) {
	for name, set := range map[string]func(h *harness){
		"discard": func(h *harness) { h.epErr = ErrNoEndpoint },
		"filter":  func(h *harness) { h.ep.Types = []string{"other"} },
		"expire":  func(h *harness) { h.rec.answer = func(context.Context, Delivery) error { return errors.New("down") } },
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			set(h)
			h.store.setFail("remove", errors.New("refused"))
			h.store.add(ev("t", "", "x"))
			h.start(DispatcherConfig{Lifetime: time.Nanosecond, Retry: resil.Retry{Delay: time.Hour}})
			eventually(t, "the log", func() bool { return strings.Contains(h.logs.String(), "refused") })
			if len(h.store.snapshot()) != 1 {
				t.Fatal("dropped")
			}
		})
	}
}

func TestDispatcherLogsQueueFailures(t *testing.T) {
	for method, want := range map[string]string{
		"waiting": "cannot look for webhooks",
		"claim":   "cannot look for webhooks",
		"hold":    "cannot send webhooks",
		"due":     "cannot send webhooks",
		"release": "cannot send webhooks",
	} {
		t.Run(method, func(t *testing.T) {
			h := newHarness(t)
			h.store.setFail(method, errors.New("refused"))
			h.store.add(ev("t", "", "x"))
			h.start(DispatcherConfig{})
			eventually(t, "the log", func() bool { return strings.Contains(h.logs.String(), want) })
		})
	}
}

// A dispatcher whose lease was taken over stops sending the tenant's
// events.
func TestDispatcherStopsWithoutItsLease(t *testing.T) {
	h := newHarness(t)
	h.store.add(ev("t", "", "x"))
	d := h.dispatcher(DispatcherConfig{})
	h.store.mu.Lock()
	h.store.leases["t"] = &memLease{owner: "another", expires: time.Now().Add(time.Hour)}
	h.store.mu.Unlock()
	d.drain(t.Context(), t.Context(), "t", "me", 0)
	if h.rec.calls.Load() != 0 || h.store.count("due") != 0 {
		t.Fatal("sent without the lease")
	}
}

func TestDispatcherBoundsTenants(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		var inFlight, most atomic.Int32
		release := make(chan struct{})
		h.rec.answer = func(context.Context, Delivery) error {
			n := inFlight.Add(1)
			defer inFlight.Add(-1)
			for old := most.Load(); n > old && !most.CompareAndSwap(old, n); old = most.Load() {
			}
			<-release
			return nil
		}
		for _, tenant := range []string{"a", "b", "c"} {
			h.store.add(ev(tenant, "", tenant))
		}
		h.start(DispatcherConfig{Tenants: 2})
		eventually(t, "two at work", func() bool { return inFlight.Load() == 2 })
		time.Sleep(20 * time.Millisecond)
		synctest.Wait()
		close(release)
		eventually(t, "all three", func() bool { return len(h.rec.got()) == 3 })
		if most.Load() != 2 {
			t.Fatalf("%d at once", most.Load())
		}
	})
}

func TestDispatcherMiddlewareOrder(t *testing.T) {
	h := newHarness(t)
	var order []string
	var mu sync.Mutex
	mark := func(name string) Middleware {
		return func(next Handler) Handler {
			return func(ctx context.Context, d Delivery) error {
				mu.Lock()
				order = append(order, name)
				mu.Unlock()
				return next(ctx, d)
			}
		}
	}
	h.store.add(Event{Tenant: "t", Headers: map[string]string{"traceparent": "x"}})
	h.start(DispatcherConfig{Middleware: []Middleware{mark("outer"), mark("inner")}})
	eventually(t, "the delivery", func() bool { return len(h.out.of(Delivered)) == 1 })
	mu.Lock()
	defer mu.Unlock()
	if strings.Join(order, " ") != "outer inner" || h.out.of(Delivered)[0].Event.Headers["traceparent"] != "x" {
		t.Fatal(order)
	}
}

// The default sender refuses an endpoint on the loopback address, as any
// internal one.
func TestDispatcherSendsWithAGuardedSenderByDefault(t *testing.T) {
	var got atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { got.Add(1) }))
	defer server.Close()
	h := newHarness(t)
	h.ep.URL = server.URL
	h.store.add(ev("t", "", "x"))
	cfg := h.config(DispatcherConfig{Retry: resil.Retry{Delay: time.Hour}})
	cfg.Send = nil
	d, err := newDispatcher(h.store, h, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = d.Close() }()
	eventually(t, "the refusal", func() bool { return len(h.out.of(Failed)) == 1 })
	if err := h.out.of(Failed)[0].Err; !errors.Is(err, client.ErrBlocked) || got.Load() != 0 {
		t.Fatal(err)
	}
}

// Shutdown lets an attempt under way finish and be recorded.
func TestDispatcherShutdownFinishesAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		asked, release := make(chan struct{}, 1), make(chan struct{})
		h.rec.answer = func(context.Context, Delivery) error {
			asked <- struct{}{}
			<-release
			return nil
		}
		h.store.add(ev("t", "", "x"))
		d := h.start(DispatcherConfig{})
		<-asked
		done := make(chan error, 1)
		go func() { done <- d.Shutdown(t.Context()) }()
		synctest.Wait() // Shutdown is waiting for the attempt
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if len(h.store.snapshot()) != 0 || len(h.out.of(Delivered)) != 1 {
			t.Fatal("the attempt was not finished")
		}
		if err := d.Wait(); err != nil {
			t.Fatal(err)
		}
	})
}

// Stopping without time abandons the attempt under way, which does not
// count, and leaves the tenant free.
func TestDispatcherStopAbandonsAttempts(t *testing.T) {
	for _, how := range []string{"shutdown", "close"} {
		t.Run(how, func(t *testing.T) {
			h := newHarness(t)
			asked := make(chan struct{}, 1)
			h.rec.answer = func(ctx context.Context, _ Delivery) error {
				asked <- struct{}{}
				<-ctx.Done()
				return ctx.Err()
			}
			h.store.add(ev("t", "", "x"))
			d := h.start(DispatcherConfig{})
			<-asked
			if how == "close" {
				if err := d.Close(); err != nil {
					t.Fatal(err)
				}
			} else {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
				defer cancel()
				if err := d.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal(err)
				}
				if err := d.Wait(); err != nil {
					t.Fatal(err)
				}
			}
			if e := h.store.snapshot(); len(e) != 1 || e[0].attempts != 0 {
				t.Fatalf("%+v", e)
			}
			if _, held := h.store.lease("t"); held {
				t.Fatal("the tenant stayed taken")
			}
			if strings.Contains(h.logs.String(), "level=ERROR") || strings.Contains(h.logs.String(), "level=WARN") {
				t.Fatalf("logged %s", h.logs.String())
			}
		})
	}
}

func TestDispatcherLifecycle(t *testing.T) {
	h := newHarness(t)
	d := h.dispatcher(DispatcherConfig{})
	if err := d.Wait(); err != nil {
		t.Fatal(err)
	}
	if err := d.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := d.Start(t.Context()); err == nil {
		t.Fatal("started twice")
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestDispatcherSweep(t *testing.T) {
	h := newHarness(t)
	h.store.add(ev("t", "a", "old"), ev("t", "b", "new"))
	h.store.mu.Lock()
	h.store.events[0].created = time.Now().Add(-DefaultLifetime - staleGrace - time.Minute)
	h.store.mu.Unlock()
	d := h.dispatcher(DispatcherConfig{})
	if err := d.Sweep(t.Context()); err != nil {
		t.Fatal(err)
	}
	if e := h.store.snapshot(); len(e) != 1 || e[0].event.ID != "new" || !strings.Contains(h.logs.String(), "count=1") {
		t.Fatalf("%+v, logged %s", e, h.logs.String())
	}
	h.store.setFail("expire", errors.New("refused"))
	if err := d.Sweep(t.Context()); err == nil || !strings.Contains(err.Error(), "refused") {
		t.Fatal(err)
	}
}

func TestNewDispatcherValidates(t *testing.T) {
	h := newHarness(t)
	if _, err := NewDispatcher(nil, h, DispatcherConfig{}); err == nil {
		t.Fatal("nil queue accepted")
	}
	q := newQueue(t, &fakeDB{answer: func(string, []driver.NamedValue) reply { return reply{cols: []string{"tenant"}} }}, QueueConfig{})
	if _, err := NewDispatcher(q, nil, DispatcherConfig{}); err == nil {
		t.Fatal("nil resolver accepted")
	}
	for _, cfg := range []DispatcherConfig{
		{Retry: resil.Retry{Multiplier: 0.5}},
		{Interval: -1}, {Lifetime: -1}, {InFlight: -1}, {Tenants: -1}, {Timeout: -1},
	} {
		if _, err := NewDispatcher(q, h, cfg); err == nil {
			t.Fatalf("%+v accepted", cfg)
		}
	}
	d, err := NewDispatcher(q, ResolverFunc(h.Resolve), DispatcherConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if d.cfg.Interval != DefaultInterval || d.cfg.Lifetime != DefaultLifetime || d.cfg.InFlight != DefaultInFlight ||
		d.cfg.Tenants != DefaultTenants || d.cfg.Retry.Delay != DefaultRetryDelay || d.cfg.Retry.MaxDelay != DefaultMaxRetryDelay ||
		d.round != DefaultTimeout+10*time.Second || d.lease != DefaultTimeout+20*time.Second {
		t.Fatalf("%+v", d.cfg)
	}
	if err := d.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestEndpointAccepts(t *testing.T) {
	ep := Endpoint{Types: []string{"user.*", "session.ended"}}
	for typ, want := range map[string]bool{"user.created": true, "user.": true, "session.ended": true, "session.started": false, "users": false} {
		if ep.Accepts(typ) != want {
			t.Fatalf("%s: %v", typ, !want)
		}
	}
	if !(Endpoint{}).Accepts("anything") {
		t.Fatal("an endpoint without types refused")
	}
	if !(Endpoint{Types: []string{"*"}}).Accepts("x") {
		t.Fatal("* refused")
	}
}

func TestResultString(t *testing.T) {
	for r, want := range map[Result]string{Delivered: "delivered", Failed: "failed", Expired: "expired",
		Discarded: "discarded", Filtered: "filtered", 0: "unknown", 99: "unknown"} {
		if r.String() != want {
			t.Fatalf("%d: %s", r, r.String())
		}
	}
}

func TestResolverFunc(t *testing.T) {
	r := ResolverFunc(func(_ context.Context, tenant string) (Endpoint, error) {
		return Endpoint{URL: "https://" + tenant}, nil
	})
	if ep, err := r.Resolve(t.Context(), "t.example"); err != nil || ep.URL != "https://t.example" {
		t.Fatalf("%+v %v", ep, err)
	}
}

type traceKey struct{}

func TestDispatcherExtractsTheContextOfEachEvent(t *testing.T) {
	h := newHarness(t)
	var mu sync.Mutex
	seen := map[string]string{}
	note := func(ctx context.Context, where string) {
		mu.Lock()
		defer mu.Unlock()
		v, _ := ctx.Value(traceKey{}).(string)
		seen[where] = v
	}
	h.store.add(Event{Tenant: "t", Headers: map[string]string{"traceparent": "x"}})
	h.start(DispatcherConfig{
		Extract: func(ctx context.Context, headers map[string]string) context.Context {
			return context.WithValue(ctx, traceKey{}, headers["traceparent"])
		},
		Send: func(ctx context.Context, d Delivery) error {
			note(ctx, "send")
			return resil.Stop(errors.New("refused"))
		},
		DeadLetter: func(ctx context.Context, e Event, err error) error {
			note(ctx, "dead letter")
			return nil
		},
	})
	eventually(t, "the event given up", func() bool { return len(h.out.of(Expired)) == 1 })
	mu.Lock()
	defer mu.Unlock()
	if seen["send"] != "x" || seen["dead letter"] != "x" {
		t.Fatal(seen)
	}
}
