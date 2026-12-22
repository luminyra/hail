// Package integration runs hail's queue and dispatcher against PostgreSQL.
// It is a separate module so that the driver stays out of hail's
// dependencies; run it with make integration.
package integration

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/luminyra/hail"
	"github.com/luminyra/resil"
)

var secret = hail.NewSecret()

// backend records the bodies posted to it and answers as answer says.
type backend struct {
	mu     sync.Mutex
	got    []string
	answer func(body string) int
}

func (b *backend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := hail.Verifier{Secrets: []hail.Secret{secret}}.VerifyRequest(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	status := http.StatusOK
	if b.answer != nil {
		status = b.answer(string(body))
	}
	if status == http.StatusOK {
		b.mu.Lock()
		b.got = append(b.got, string(body))
		b.mu.Unlock()
	}
	w.WriteHeader(status)
}

func (b *backend) accepted() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.got)
}

// logs is a bytes.Buffer that the dispatcher may write while the test reads.
type logs struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

type fixture struct {
	t     *testing.T
	db    *sql.DB
	table string
	queue *hail.Queue
	logs  *logs
	mu    sync.Mutex
	urls  map[string]string
}

func setUp(t *testing.T) *fixture {
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		t.Skip("POSTGRES_DSN is not set")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec("CREATE SCHEMA IF NOT EXISTS hooks"); err != nil {
		t.Fatal(err)
	}
	table := "hooks.t" + strings.ReplaceAll(uuid.NewV7().String(), "-", "")
	queue, err := hail.NewQueue(db, hail.QueueConfig{Table: table})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 { // idempotent
		if err := queue.CreateTables(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	return &fixture{t: t, db: db, table: table, queue: queue, logs: &logs{}, urls: map[string]string{}}
}

// tenant names a tenant whose webhooks go to b.
func (f *fixture) tenant(b http.Handler) string {
	f.t.Helper()
	server := httptest.NewServer(b)
	f.t.Cleanup(server.Close)
	name := "tenant-" + uuid.NewV7().String()
	f.mu.Lock()
	f.urls[name] = server.URL
	f.mu.Unlock()
	return name
}

func (f *fixture) Resolve(_ context.Context, tenant string) (hail.Endpoint, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	url, ok := f.urls[tenant]
	if !ok {
		return hail.Endpoint{}, hail.ErrNoEndpoint
	}
	return hail.Endpoint{URL: url, Secrets: []hail.Secret{secret}}, nil
}

func (f *fixture) stage(tenant, key, body string) {
	f.t.Helper()
	if err := f.queue.Enqueue(f.t.Context(), nil, hail.Event{Tenant: tenant, Key: key, Payload: []byte(body)}); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) config(cfg hail.DispatcherConfig) hail.DispatcherConfig {
	cfg.Logger = slog.New(slog.NewTextHandler(f.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	if cfg.Interval == 0 {
		cfg.Interval = 20 * time.Millisecond
	}
	if cfg.Retry.Delay == 0 {
		cfg.Retry = resil.Retry{Delay: 50 * time.Millisecond, MaxDelay: 100 * time.Millisecond}
	}
	// The test servers listen on the loopback address, which the default
	// client refuses.
	cfg.Send = (&hail.Sender{Client: &http.Client{}}).Send
	return cfg
}

// start runs a dispatcher of the queue, quick to look and to try again.
func (f *fixture) start(cfg hail.DispatcherConfig) *hail.Dispatcher {
	f.t.Helper()
	d, err := hail.NewDispatcher(f.queue, f, f.config(cfg))
	if err != nil {
		f.t.Fatal(err)
	}
	if err := d.Start(f.t.Context()); err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(func() {
		if err := d.Close(); err != nil {
			f.t.Error(err)
		}
	})
	return d
}

func (f *fixture) rows(query string) int {
	f.t.Helper()
	var n int
	query = strings.NewReplacer("{events}", f.table, "{leases}", f.table+"_leases").Replace(query)
	if err := f.db.QueryRowContext(f.t.Context(), query).Scan(&n); err != nil {
		f.t.Fatal(err)
	}
	return n
}

func (f *fixture) exec(query string, args ...any) {
	f.t.Helper()
	query = strings.NewReplacer("{events}", f.table, "{leases}", f.table+"_leases").Replace(query)
	if _, err := f.db.ExecContext(f.t.Context(), query, args...); err != nil {
		f.t.Fatal(err)
	}
}

func eventually(t *testing.T, what string, done func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !done(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("waited in vain for %s", what)
		}
	}
}

func TestSchemaIsIdempotentAndUnqualifiedNamesWork(t *testing.T) {
	f := setUp(t)
	q, err := hail.NewQueue(f.db, hail.QueueConfig{})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := q.CreateTables(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if err := q.Enqueue(t.Context(), nil, hail.Event{Tenant: "x", Payload: []byte("{}")}); err != nil {
		t.Fatal(err)
	}
	if n, err := q.Purge(t.Context(), "x"); err != nil || n != 1 {
		t.Fatalf("purged %d: %v", n, err)
	}
}

func TestDeliversSignedWithHeadersKept(t *testing.T) {
	f := setUp(t)
	got := &backend{}
	tenant := f.tenant(got)
	var outcomes sync.Map
	err := f.queue.Enqueue(t.Context(), nil, hail.Event{ID: "msg_1", Tenant: tenant, Key: "ada", Type: "user.created",
		Payload: []byte(`{"a":1}`), Headers: map[string]string{"traceparent": "00-x"}})
	if err != nil {
		t.Fatal(err)
	}
	f.start(hail.DispatcherConfig{OnOutcome: func(_ context.Context, o hail.Outcome) { outcomes.Store(o.Event.ID, o) }})
	eventually(t, "the delivery", func() bool { _, ok := outcomes.Load("msg_1"); return ok })
	v, _ := outcomes.Load("msg_1")
	o := v.(hail.Outcome)
	if o.Result != hail.Delivered || o.Attempt != 1 || o.Event.Headers["traceparent"] != "00-x" || o.Event.Type != "user.created" ||
		o.Event.Key != "ada" || o.Event.CreatedAt.IsZero() || !slices.Equal(got.accepted(), []string{`{"a":1}`}) {
		t.Fatalf("%+v %v", o, got.accepted())
	}
}

func TestSlowEndpointDelaysNoOtherTenant(t *testing.T) {
	f := setUp(t)
	release := make(chan struct{})
	slow := f.tenant(&backend{answer: func(string) int { <-release; return http.StatusOK }})
	defer close(release)
	quickly := &backend{}
	quick := f.tenant(quickly)
	for range 20 {
		f.stage(slow, uuid.NewV7().String(), "slow")
	}
	f.stage(quick, "ada", "quick")
	f.start(hail.DispatcherConfig{})
	eventually(t, "the quick tenant's webhook", func() bool { return len(quickly.accepted()) == 1 })
}

// What one key's endpoint refuses holds back that key's later events alone,
// which follow in order once it is accepted.
func TestOrderWithinAKey(t *testing.T) {
	f := setUp(t)
	var mu sync.Mutex
	refusals := 3
	got := &backend{answer: func(body string) int {
		mu.Lock()
		defer mu.Unlock()
		if body == "ada 1" && refusals > 0 {
			refusals--
			return http.StatusServiceUnavailable
		}
		return http.StatusOK
	}}
	id := f.tenant(got)
	f.stage(id, "ada", "ada 1")
	f.stage(id, "ada", "ada 2")
	f.stage(id, "bob", "bob 1")
	f.start(hail.DispatcherConfig{})
	eventually(t, "all three", func() bool { return len(got.accepted()) == 3 })
	if want := []string{"bob 1", "ada 1", "ada 2"}; !slices.Equal(got.accepted(), want) {
		t.Fatalf("got %v, want %v", got.accepted(), want)
	}
	eventually(t, "an empty queue", func() bool { return f.rows("SELECT count(*) FROM {events}") == 0 })
	eventually(t, "the lease to go", func() bool { return f.rows("SELECT count(*) FROM {leases}") == 0 })
}

// The same key of two tenants is two keys.
func TestKeysAreScopedToTheirTenant(t *testing.T) {
	f := setUp(t)
	down := f.tenant(&backend{answer: func(string) int { return http.StatusInternalServerError }})
	up := &backend{}
	other := f.tenant(up)
	f.stage(down, "ada", "down")
	f.stage(other, "ada", "up")
	f.start(hail.DispatcherConfig{Retry: resil.Retry{Delay: time.Hour}})
	eventually(t, "the other tenant's", func() bool { return len(up.accepted()) == 1 })
}

// An endpoint that is down is left alone between rounds, for longer each
// time, and what was not sent to it keeps all its attempts.
func TestFailingEndpointIsLeftAlone(t *testing.T) {
	f := setUp(t)
	id := f.tenant(&backend{answer: func(string) int { return http.StatusInternalServerError }})
	for range 30 {
		f.stage(id, uuid.NewV7().String(), "news")
	}
	f.start(hail.DispatcherConfig{Retry: resil.Retry{Delay: time.Hour}})
	eventually(t, "a round", func() bool { return f.rows("SELECT count(*) FROM {events} WHERE attempts = 1") == 8 })
	time.Sleep(200 * time.Millisecond)
	if tried := f.rows("SELECT count(*) FROM {events} WHERE attempts > 0"); tried != 8 {
		t.Fatalf("%d were tried", tried)
	}
	if f.rows("SELECT count(*) FROM {events} WHERE last_error = 'hail: endpoint answered 500'") != 8 {
		t.Fatal("the error was not kept")
	}
	if f.rows("SELECT count(*) FROM {leases} WHERE strikes = 1 AND expires_at > now() + interval '30 minutes'") != 1 {
		t.Fatal("the tenant was not left alone")
	}
	if !strings.Contains(f.logs.String(), "webhook not accepted") {
		t.Fatalf("logged %s", f.logs.String())
	}
}

// Each round in a row that an endpoint accepts nothing leaves it alone for
// longer, and one it accepts forgets them.
func TestStrikesGrowAndReset(t *testing.T) {
	f := setUp(t)
	var down atomic.Bool
	down.Store(true)
	got := &backend{answer: func(string) int {
		if down.Load() {
			return http.StatusInternalServerError
		}
		return http.StatusOK
	}}
	id := f.tenant(got)
	f.stage(id, "ada", "news")
	f.start(hail.DispatcherConfig{Retry: resil.Retry{Delay: 20 * time.Millisecond, MaxDelay: 50 * time.Millisecond}})
	eventually(t, "three strikes", func() bool { return f.rows("SELECT count(*) FROM {leases} WHERE strikes >= 3") == 1 })
	down.Store(false)
	eventually(t, "the delivery", func() bool { return len(got.accepted()) == 1 })
	eventually(t, "the lease to go", func() bool { return f.rows("SELECT count(*) FROM {leases}") == 0 })
}

// An endpoint that asks to slow down is left alone as long as it asks.
func TestRetryAfterIsHonoured(t *testing.T) {
	f := setUp(t)
	var calls atomic.Int32
	id := f.tenant(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Retry-After", "3600")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	f.stage(id, "ada", "1")
	f.stage(id, "bob", "2")
	f.start(hail.DispatcherConfig{Retry: resil.Retry{Delay: time.Millisecond, MaxDelay: 2 * time.Hour}})
	eventually(t, "the refusals", func() bool { return f.rows("SELECT count(*) FROM {events} WHERE attempts = 1") == 2 })
	time.Sleep(200 * time.Millisecond)
	if calls.Load() != 2 || f.rows("SELECT count(*) FROM {events} WHERE due_at > now() + interval '50 minutes'") != 2 ||
		f.rows("SELECT count(*) FROM {leases} WHERE expires_at > now() + interval '50 minutes'") != 1 {
		t.Fatalf("called %d times", calls.Load())
	}
}

// An event that was accepted but cannot be forgotten is not sent again and
// again without pause.
func TestUnrecordedOutcomeIsNotHammered(t *testing.T) {
	f := setUp(t)
	got := &backend{}
	id := f.tenant(got)
	f.stage(id, "ada", "news")
	fn := "refuse_" + strings.ReplaceAll(uuid.NewV7().String(), "-", "")
	f.exec(`CREATE FUNCTION hooks.` + fn + `() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$`)
	f.exec(`CREATE TRIGGER refuse BEFORE DELETE ON {events} FOR EACH ROW EXECUTE FUNCTION hooks.` + fn + `()`)
	f.start(hail.DispatcherConfig{Retry: resil.Retry{Delay: time.Hour}})
	eventually(t, "the attempt", func() bool { return len(got.accepted()) == 1 })
	time.Sleep(200 * time.Millisecond)
	if n := len(got.accepted()); n != 1 {
		t.Fatalf("sent %d times", n)
	}
	if !strings.Contains(f.logs.String(), "cannot send webhooks") {
		t.Fatalf("logged %s", f.logs.String())
	}
}

// Events that are refused again and again take turns with newer ones.
func TestRefusedEventsStarveNoOthers(t *testing.T) {
	f := setUp(t)
	got := &backend{answer: func(body string) int {
		if body == "bad" {
			return http.StatusUnprocessableEntity
		}
		return http.StatusOK
	}}
	id := f.tenant(got)
	for range 40 {
		f.stage(id, uuid.NewV7().String(), "bad")
	}
	f.stage(id, "ada", "good")
	f.start(hail.DispatcherConfig{Retry: resil.Retry{Delay: time.Millisecond, MaxDelay: time.Millisecond}})
	eventually(t, "the good one", func() bool { return len(got.accepted()) == 1 })
}

// While all that is left waits its turn behind an event to be tried again,
// the tenant is not taken up.
func TestBlockedEventsAreLeft(t *testing.T) {
	f := setUp(t)
	id := f.tenant(&backend{answer: func(string) int { return http.StatusInternalServerError }})
	f.stage(id, "ada", "1")
	f.stage(id, "ada", "2")
	f.start(hail.DispatcherConfig{Retry: resil.Retry{Delay: time.Hour}})
	eventually(t, "the rest", func() bool {
		return f.rows("SELECT count(*) FROM {leases} WHERE expires_at > now() + interval '30 minutes'") == 1
	})
	version := func() int { return f.rows("SELECT xmin::text::bigint FROM {leases}") }
	f.exec("UPDATE {leases} SET expires_at = now()")
	before := version()
	time.Sleep(200 * time.Millisecond)
	if after := version(); after != before {
		t.Fatal("the lease was taken with nothing to send")
	}
}

// lost fails to resolve any endpoint, and records how long it was given.
type lost struct{ given chan time.Duration }

func (l lost) Resolve(ctx context.Context, _ string) (hail.Endpoint, error) {
	deadline, _ := ctx.Deadline()
	select {
	case l.given <- time.Until(deadline):
	default:
	}
	return hail.Endpoint{}, errors.New("database lost")
}

// An event that could not be tried keeps its attempts and is not dropped,
// however old, and trying has a deadline within the lease.
func TestEventNotSentIsNoAttempt(t *testing.T) {
	f := setUp(t)
	id := f.tenant(&backend{})
	f.stage(id, "ada", "news")
	resolver := lost{given: make(chan time.Duration, 1)}
	d, err := hail.NewDispatcher(f.queue, resolver,
		f.config(hail.DispatcherConfig{Lifetime: time.Nanosecond, Retry: resil.Retry{Delay: time.Hour}, Timeout: 10 * time.Second}))
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = d.Close() }()
	if given := <-resolver.given; given <= 0 || given > 25*time.Second {
		t.Fatalf("given %v", given)
	}
	eventually(t, "the failure", func() bool { return strings.Contains(f.logs.String(), "database lost") })
	if f.rows("SELECT count(*) FROM {events} WHERE attempts = 0") != 1 {
		t.Fatal("the event was counted or dropped")
	}
}

func TestOldFailingEventIsDeadLettered(t *testing.T) {
	f := setUp(t)
	var gone atomic.Int32
	id := f.tenant(&backend{answer: func(string) int { return http.StatusGone }})
	f.stage(id, "ada", "ada@example.test")
	var dead atomic.Value
	f.start(hail.DispatcherConfig{
		Lifetime: 300 * time.Millisecond,
		Gone:     func(context.Context, string, hail.Endpoint) { gone.Add(1) },
		DeadLetter: func(_ context.Context, e hail.Event, err error) error {
			dead.Store(string(e.Payload) + " " + err.Error())
			return nil
		},
	})
	eventually(t, "the drop", func() bool { return f.rows("SELECT count(*) FROM {events}") == 0 })
	out := f.logs.String()
	if strings.Count(out, "webhook not delivered and dropped") != 1 || strings.Contains(out, "ada@") {
		t.Fatalf("logged %s", out)
	}
	if dead.Load() != "ada@example.test hail: endpoint answered 410" || gone.Load() == 0 {
		t.Fatalf("dead letter %v, gone %d", dead.Load(), gone.Load())
	}
}

// A tenant without an endpoint has its events dropped.
func TestNoEndpointDiscards(t *testing.T) {
	f := setUp(t)
	f.stage("nobody", "ada", "news")
	var discarded atomic.Int32
	f.start(hail.DispatcherConfig{OnOutcome: func(_ context.Context, o hail.Outcome) {
		if o.Result == hail.Discarded {
			discarded.Add(1)
		}
	}})
	eventually(t, "the drop", func() bool { return discarded.Load() == 1 })
	if f.rows("SELECT count(*) FROM {events}") != 0 {
		t.Fatal("kept")
	}
}

// Stopping neither waits for a slow endpoint nor counts the attempt it cuts
// short.
func TestCloseAbandonsAttempts(t *testing.T) {
	f := setUp(t)
	asked, release := make(chan struct{}, 1), make(chan struct{})
	id := f.tenant(&backend{answer: func(string) int {
		asked <- struct{}{}
		<-release
		return http.StatusOK
	}})
	defer close(release)
	f.stage(id, "ada", "news")
	d := f.start(hail.DispatcherConfig{})
	<-asked
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := d.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if err := d.Wait(); err != nil {
		t.Fatal(err)
	}
	if f.rows("SELECT count(*) FROM {events} WHERE attempts = 0") != 1 || f.rows("SELECT count(*) FROM {leases}") != 0 {
		t.Fatal("the cut attempt was counted, or the tenant stayed taken")
	}
}

// Shutdown with time lets an attempt under way finish and be recorded.
func TestShutdownFinishesAttempts(t *testing.T) {
	f := setUp(t)
	asked := make(chan struct{}, 1)
	release := make(chan struct{})
	got := &backend{answer: func(string) int {
		asked <- struct{}{}
		<-release
		return http.StatusOK
	}}
	id := f.tenant(got)
	f.stage(id, "ada", "news")
	d := f.start(hail.DispatcherConfig{})
	<-asked
	done := make(chan error, 1)
	go func() { done <- d.Shutdown(t.Context()) }()
	time.Sleep(50 * time.Millisecond)
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if f.rows("SELECT count(*) FROM {events}") != 0 || len(got.accepted()) != 1 {
		t.Fatal("the attempt was not finished")
	}
}

func TestEnqueueOnlyOnCommitAndAccepted(t *testing.T) {
	f := setUp(t)
	quiet := "quiet"
	q, err := hail.NewQueue(f.db, hail.QueueConfig{Table: f.table, Accept: func(_ context.Context, tx *sql.Tx, e hail.Event) (bool, error) {
		var one int
		if err := tx.QueryRow("SELECT 1").Scan(&one); err != nil {
			return false, err
		}
		return e.Tenant != quiet, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(t.Context(), nil, hail.Event{Tenant: quiet, Key: "ada"}); err != nil {
		t.Fatal(err)
	}
	tx, err := f.db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(t.Context(), tx, hail.Event{Tenant: "loud", Key: "ada"}, hail.Event{Tenant: "loud", Key: "bob"}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if n := f.rows("SELECT count(*) FROM {events}"); n != 0 {
		t.Fatalf("staged %d", n)
	}
	if err := q.Enqueue(t.Context(), nil, hail.Event{Tenant: "loud"}); err != nil {
		t.Fatal(err)
	}
	if n := f.rows("SELECT count(*) FROM {events} WHERE order_key IS NULL AND headers = '{}'"); n != 1 {
		t.Fatalf("staged %d", n)
	}
}

// A transaction that enqueues for a key holds back another one's until it
// ends, so that they are sent in the order they commit.
func TestKeyOrderFollowsCommits(t *testing.T) {
	f := setUp(t)
	first, err := f.db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.queue.Enqueue(t.Context(), first, hail.Event{Tenant: "t", Key: "ada", Payload: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	second := make(chan error, 1)
	go func() {
		second <- f.queue.Enqueue(t.Context(), nil, hail.Event{Tenant: "t", Key: "ada", Payload: []byte("2")})
	}()
	select {
	case err := <-second:
		t.Fatalf("not held back: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	if err := first.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-second; err != nil {
		t.Fatal(err)
	}
	if f.rows("SELECT count(*) FROM {events} a JOIN {events} b ON a.seq < b.seq WHERE a.payload = '1' AND b.payload = '2'") != 1 {
		t.Fatal("out of order")
	}
}

// What stands behind an event that waits for its retry waits with it, so
// that an endpoint long down leaves nothing due to be looked through.
func TestBlockedKeyHasNothingDue(t *testing.T) {
	f := setUp(t)
	id := f.tenant(&backend{answer: func(string) int { return http.StatusServiceUnavailable }})
	f.stage(id, "ada", "ada 1")
	f.stage(id, "ada", "ada 2")
	f.start(hail.DispatcherConfig{Retry: resil.Retry{Delay: time.Hour}})
	eventually(t, "the refusal", func() bool { return f.rows("SELECT count(*) FROM {events} WHERE attempts = 1") == 1 })
	f.stage(id, "ada", "ada 3")
	if due := f.rows("SELECT count(*) FROM {events} WHERE due_at <= now()"); due != 0 {
		t.Fatalf("%d are due", due)
	}
	if n := f.rows("SELECT count(*) FROM {events} WHERE attempts = 0"); n != 2 {
		t.Fatalf("%d untried", n)
	}
}

// A backlog is not kept for longer than a day past its lifetime, tried or
// not, nor are leases that long run out.
func TestSweepDropsStaleEvents(t *testing.T) {
	f := setUp(t)
	id := f.tenant(&backend{})
	f.stage(id, "ada", "old")
	f.stage(id, "bob", "older than its lifetime")
	f.stage(id, "cat", "new")
	for key, age := range map[string]string{"ada": "97 hours", "bob": "73 hours"} {
		f.exec("UPDATE {events} SET created_at = now() - $1::interval WHERE order_key = $2", age, key)
	}
	f.exec("INSERT INTO {leases} (tenant, owner, expires_at) VALUES ('stale', 'x', now() - interval '97 hours'), ('fresh', 'x', now())")
	d, err := hail.NewDispatcher(f.queue, f, f.config(hail.DispatcherConfig{}))
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Sweep(t.Context()); err != nil {
		t.Fatal(err)
	}
	if f.rows("SELECT count(*) FROM {events}") != 2 || f.rows("SELECT count(*) FROM {events} WHERE order_key = 'ada'") != 0 {
		t.Fatal("the wrong events were dropped")
	}
	if f.rows("SELECT count(*) FROM {leases}") != 1 {
		t.Fatal("the wrong leases were dropped")
	}
	if !strings.Contains(f.logs.String(), "count=1") {
		t.Fatalf("logged %s", f.logs.String())
	}
}

// Dispatchers sharing a queue deliver each event once, between them.
func TestDispatchersShareAQueue(t *testing.T) {
	f := setUp(t)
	got := &backend{}
	var tenants []string
	for range 5 {
		tenants = append(tenants, f.tenant(got))
	}
	for i := range 100 {
		f.stage(tenants[i%len(tenants)], fmt.Sprint(i%7), fmt.Sprint(i))
	}
	for range 3 {
		f.start(hail.DispatcherConfig{Tenants: 2})
	}
	eventually(t, "every event", func() bool { return f.rows("SELECT count(*) FROM {events}") == 0 })
	if n := len(got.accepted()); n != 100 {
		t.Fatalf("delivered %d", n)
	}
}

// PostgreSQL refuses NUL and invalid UTF-8 in text, which a receiver's error
// message may hold: the attempt must count and back off all the same.
func TestUnstorableErrorTextBacksOff(t *testing.T) {
	f := setUp(t)
	tenant := f.tenant(&backend{})
	f.stage(tenant, "", "one")
	cfg := f.config(hail.DispatcherConfig{Retry: resil.Retry{Delay: time.Hour, MaxDelay: time.Hour}})
	cfg.Send = func(context.Context, hail.Delivery) error { return errors.New("bad\x00 token \xc7\xeb") }
	d, err := hail.NewDispatcher(f.queue, f, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	for deadline := time.Now().Add(10 * time.Second); f.rows("SELECT count(*) FROM {events} WHERE attempts = 1 AND due_at > now() AND last_error = 'bad token \uFFFD'") != 1; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("attempt not recorded:\n%s", f.logs)
		}
	}
}
