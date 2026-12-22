package hail

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
)

// reply is what fakeDB answers a statement with.
type reply struct {
	cols     []string
	rows     [][]driver.Value
	affected int64
	err      error
}

// fakeDB is a database/sql driver that records each statement and answers it
// as answer says, so that the queue's SQL runs through database/sql without a
// server. The integration module runs the same statements on PostgreSQL.
type fakeDB struct {
	mu        sync.Mutex
	stmts     []string
	args      [][]driver.NamedValue
	answer    func(query string, args []driver.NamedValue) reply
	beginErr  error
	commitErr error
	commits   int
	rollbacks int
}

func (f *fakeDB) open(t *testing.T) *sql.DB {
	db := sql.OpenDB(f)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func (f *fakeDB) Connect(context.Context) (driver.Conn, error) { return f, nil }
func (f *fakeDB) Driver() driver.Driver                        { return nil }
func (f *fakeDB) Prepare(string) (driver.Stmt, error)          { return nil, errors.New("no prepare") }
func (f *fakeDB) Close() error                                 { return nil }
func (f *fakeDB) Begin() (driver.Tx, error) {
	return f.BeginTx(context.Background(), driver.TxOptions{})
}
func (f *fakeDB) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	if f.beginErr != nil {
		return nil, f.beginErr
	}
	return fakeTx{f}, nil
}

type fakeTx struct{ db *fakeDB }

func (t fakeTx) Commit() error {
	t.db.mu.Lock()
	defer t.db.mu.Unlock()
	t.db.commits++
	return t.db.commitErr
}

func (t fakeTx) Rollback() error {
	t.db.mu.Lock()
	defer t.db.mu.Unlock()
	t.db.rollbacks++
	return nil
}

func (f *fakeDB) run(query string, args []driver.NamedValue) reply {
	f.mu.Lock()
	f.stmts = append(f.stmts, query)
	f.args = append(f.args, args)
	answer := f.answer
	f.mu.Unlock()
	if answer == nil {
		return reply{affected: 1}
	}
	return answer(query, args)
}

func (f *fakeDB) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	r := f.run(query, args)
	if r.err != nil {
		return nil, r.err
	}
	return driver.RowsAffected(r.affected), nil
}

func (f *fakeDB) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	r := f.run(query, args)
	if r.err != nil {
		return nil, r.err
	}
	return &fakeRows{cols: r.cols, rows: r.rows}, nil
}

func (f *fakeDB) statements() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.stmts...)
}

type fakeRows struct {
	cols []string
	rows [][]driver.Value
}

func (r *fakeRows) Columns() []string { return r.cols }
func (r *fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(dest []driver.Value) error {
	if len(r.rows) == 0 {
		return io.EOF
	}
	copy(dest, r.rows[0])
	r.rows = r.rows[1:]
	return nil
}

func newQueue(t *testing.T, f *fakeDB, cfg QueueConfig) *Queue {
	t.Helper()
	q, err := NewQueue(f.open(t), cfg)
	if err != nil {
		t.Fatal(err)
	}
	return q
}

func TestNewQueueValidates(t *testing.T) {
	if _, err := NewQueue(nil, QueueConfig{}); err == nil {
		t.Fatal("nil database accepted")
	}
	f := &fakeDB{}
	for _, name := range []string{"bad-name", "a.b.c", "1st", "x; DROP TABLE y"} {
		if _, err := NewQueue(f.open(t), QueueConfig{Table: name}); err == nil {
			t.Fatalf("%q accepted", name)
		}
	}
	q := newQueue(t, f, QueueConfig{Table: "chat.hooks"})
	schema := q.Schema()
	if len(schema) != 4 || !strings.Contains(schema[0], "CREATE TABLE IF NOT EXISTS chat.hooks (") ||
		!strings.Contains(schema[1], "hooks_due ON chat.hooks") || !strings.Contains(schema[3], "chat.hooks_leases") {
		t.Fatalf("%q", schema)
	}
	schema[0] = ""
	if q.Schema()[0] == "" {
		t.Fatal("Schema shares its slice")
	}
	if got := Schema(""); !strings.Contains(got[0], DefaultTable+" (") {
		t.Fatalf("%q", got)
	}
}

func TestCreateTables(t *testing.T) {
	f := &fakeDB{}
	q := newQueue(t, f, QueueConfig{})
	if err := q.CreateTables(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := f.statements(); len(got) != 4 || got[0] != Schema("")[0] {
		t.Fatalf("%q", got)
	}
	f.answer = func(string, []driver.NamedValue) reply { return reply{err: errors.New("boom")} }
	if err := q.CreateTables(t.Context()); err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatal(err)
	}
}

func TestEnqueueLocksKeysInOrderAndInserts(t *testing.T) {
	f := &fakeDB{}
	q := newQueue(t, f, QueueConfig{Table: "hooks"})
	err := q.Enqueue(t.Context(), nil,
		Event{Tenant: "t", Key: "bob", Payload: []byte("1")},
		Event{ID: "given", Tenant: "t", Key: "ada", Type: "user.created", Headers: map[string]string{"a": "b"}},
		Event{Tenant: "t", Key: "bob"},
		Event{Tenant: "t"},
	)
	if err != nil {
		t.Fatal(err)
	}
	got := f.statements()
	if len(got) != 6 || !strings.Contains(got[0], "pg_advisory_xact_lock") || !strings.HasPrefix(got[2], "INSERT INTO hooks ") {
		t.Fatalf("%q", got)
	}
	if lock := f.args[0][0].Value; lock != "hooks|t|ada" {
		t.Fatalf("locked %v first", lock)
	}
	if lock := f.args[1][0].Value; lock != "hooks|t|bob" {
		t.Fatalf("locked %v second", lock)
	}
	first, second, last := f.args[2], f.args[3], f.args[5]
	if id, _ := first[0].Value.(string); len(id) != 36 || first[2].Value != "bob" || string(first[5].Value.([]byte)) != "1" || first[4].Value != "{}" {
		t.Fatalf("%v", first)
	}
	if second[0].Value != "given" || second[3].Value != "user.created" || second[4].Value != `{"a":"b"}` {
		t.Fatalf("%v", second)
	}
	if last[2].Value != nil || last[5].Value == nil {
		t.Fatalf("%v", last)
	}
	if f.commits != 1 {
		t.Fatalf("%d commits", f.commits)
	}
}

func TestEnqueueTransactions(t *testing.T) {
	ctx := t.Context()
	f := &fakeDB{}
	db := f.open(t)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	var asked *sql.Tx
	q, err := NewQueue(db, QueueConfig{
		TxOf: func(context.Context) *sql.Tx { return tx },
		Accept: func(_ context.Context, tx *sql.Tx, e Event) (bool, error) {
			asked = tx
			return e.Tenant != "quiet", nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(ctx, nil, Event{Tenant: "quiet"}, Event{Tenant: "loud"}); err != nil {
		t.Fatal(err)
	}
	if asked != tx || len(f.statements()) != 1 || f.commits != 0 {
		t.Fatalf("%q, %d commits", f.statements(), f.commits)
	}
	if err := q.Enqueue(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(ctx, nil, Event{}); err == nil {
		t.Fatal("an event without a tenant was enqueued")
	}
	_ = tx.Rollback()
}

func TestEnqueueFailures(t *testing.T) {
	ctx := t.Context()
	boom := errors.New("boom")
	f := &fakeDB{beginErr: boom}
	q := newQueue(t, f, QueueConfig{})
	if err := q.Enqueue(ctx, nil, Event{Tenant: "t"}); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	f.beginErr, f.commitErr = nil, boom
	if err := q.Enqueue(ctx, nil, Event{Tenant: "t"}); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	f.commitErr = nil
	f.answer = func(query string, _ []driver.NamedValue) reply {
		if strings.Contains(query, "advisory") {
			return reply{err: boom}
		}
		return reply{affected: 1}
	}
	if err := q.Enqueue(ctx, nil, Event{Tenant: "t", Key: "k"}); !errors.Is(err, boom) || f.rollbacks != 1 {
		t.Fatal(err)
	}
	f.answer = func(string, []driver.NamedValue) reply { return reply{err: boom} }
	if err := q.Enqueue(ctx, nil, Event{Tenant: "t"}); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	f.answer = nil
	refuse := newQueue(t, f, QueueConfig{Accept: func(context.Context, *sql.Tx, Event) (bool, error) { return false, boom }})
	if err := refuse.Enqueue(ctx, nil, Event{Tenant: "t"}); !errors.Is(err, boom) {
		t.Fatal(err)
	}
}

func TestPurge(t *testing.T) {
	f := &fakeDB{answer: func(string, []driver.NamedValue) reply { return reply{affected: 3} }}
	q := newQueue(t, f, QueueConfig{})
	if n, err := q.Purge(t.Context(), "t"); err != nil || n != 3 {
		t.Fatalf("%d %v", n, err)
	}
	f.answer = func(string, []driver.NamedValue) reply { return reply{err: errors.New("boom")} }
	if _, err := q.Purge(t.Context(), "t"); err == nil {
		t.Fatal("no error")
	}
}

func TestStoreStatements(t *testing.T) {
	ctx := t.Context()
	now := time.Now()
	f := &fakeDB{}
	q := newQueue(t, f, QueueConfig{Table: "hooks"})
	f.answer = func(query string, _ []driver.NamedValue) reply {
		switch {
		case strings.Contains(query, "WITH RECURSIVE"):
			return reply{cols: []string{"tenant"}, rows: [][]driver.Value{{"a"}, {"b"}}}
		case strings.Contains(query, "RETURNING l.strikes"):
			return reply{cols: []string{"strikes"}, rows: [][]driver.Value{{int64(2)}}}
		case strings.HasPrefix(strings.TrimSpace(query), "SELECT seq"):
			return reply{cols: []string{"seq", "id", "order_key", "event_type", "headers", "payload", "created_at", "attempts", "expired", "dead_letter_pending", "last_error"},
				rows: [][]driver.Value{
					{int64(1), "e1", "ada", "user.created", []byte(`{"x":"y"}`), []byte("p"), now, int64(2), true, false, ""},
					{int64(2), "e2", nil, "", []byte(`{}`), []byte("q"), now, int64(0), false, false, ""},
				}}
		}
		return reply{affected: 1}
	}
	tenants, err := q.waiting(ctx, 5)
	if err != nil || len(tenants) != 2 || tenants[1] != "b" {
		t.Fatalf("%v %v", tenants, err)
	}
	strikes, ok, err := q.claim(ctx, "a", "me", time.Second)
	if err != nil || !ok || strikes != 2 {
		t.Fatalf("%d %v %v", strikes, ok, err)
	}
	if ok, err := q.hold(ctx, "a", "me", time.Second); err != nil || !ok {
		t.Fatalf("%v %v", ok, err)
	}
	due, err := q.due(ctx, "a", 8, time.Hour)
	if err != nil || len(due) != 2 {
		t.Fatalf("%v %v", due, err)
	}
	first, second := due[0], due[1]
	if first.seq != 1 || first.event.ID != "e1" || first.event.Key != "ada" || first.event.Tenant != "a" || first.event.Headers["x"] != "y" ||
		first.attempts != 2 || !first.expired || !first.event.CreatedAt.Equal(now) || second.event.Key != "" || second.event.Headers != nil {
		t.Fatalf("%+v %+v", first, second)
	}
	if err := q.remove(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if err := q.postpone(ctx, first, time.Minute, "boom"); err != nil {
		t.Fatal(err)
	}
	if err := q.postpone(ctx, second, time.Minute, "boom"); err != nil {
		t.Fatal(err)
	}
	if err := q.release(ctx, "a", "me", 0, false); err != nil {
		t.Fatal(err)
	}
	if err := q.release(ctx, "a", "me", time.Minute, true); err != nil {
		t.Fatal(err)
	}
	if n, err := q.expire(ctx, time.Hour); err != nil || n != 1 {
		t.Fatalf("%d %v", n, err)
	}
	for _, stmt := range f.statements() {
		if strings.Contains(stmt, "{") && !strings.Contains(stmt, "'{}'") {
			t.Fatalf("unnamed table in %s", stmt)
		}
	}
	postponed := f.args[len(f.args)-5]
	if postponed[3].Value != nil {
		t.Fatalf("keyless postpone matched key %v", postponed[3].Value)
	}
}

// PostgreSQL refuses NUL and invalid UTF-8 in a TEXT column.
func TestPostponeStoresAnyErrorText(t *testing.T) {
	f := &fakeDB{}
	q := newQueue(t, f, QueueConfig{Table: "hooks"})
	if err := q.postpone(t.Context(), queued{seq: 1}, time.Minute, "bad\x00 token \xc7\xeb 签名"); err != nil {
		t.Fatal(err)
	}
	if got := f.args[len(f.args)-1][4].Value; got != "bad token \uFFFD 签名" {
		t.Fatalf("stored %q", got)
	}
}

func TestStoreFailures(t *testing.T) {
	ctx := t.Context()
	boom := errors.New("boom")
	f := &fakeDB{answer: func(string, []driver.NamedValue) reply { return reply{err: boom} }}
	q := newQueue(t, f, QueueConfig{})
	if _, err := q.waiting(ctx, 1); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	if _, _, err := q.claim(ctx, "a", "me", time.Second); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	if _, err := q.hold(ctx, "a", "me", time.Second); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	if _, err := q.due(ctx, "a", 1, time.Hour); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	if _, err := q.expire(ctx, time.Hour); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	// A lease held by another is no claim.
	f.answer = func(string, []driver.NamedValue) reply { return reply{cols: []string{"strikes"}} }
	if _, ok, err := q.claim(ctx, "a", "me", time.Second); err != nil || ok {
		t.Fatalf("%v %v", ok, err)
	}
	// Rows that do not scan.
	f.answer = func(string, []driver.NamedValue) reply {
		return reply{cols: []string{"a", "b"}, rows: [][]driver.Value{{"x", "y"}}}
	}
	if _, err := q.waiting(ctx, 1); err == nil {
		t.Fatal("scanned two columns into one")
	}
	if _, err := q.due(ctx, "a", 1, time.Hour); err == nil {
		t.Fatal("scanned two columns into nine")
	}
	f.answer = func(string, []driver.NamedValue) reply {
		return reply{cols: []string{"seq", "id", "order_key", "event_type", "headers", "payload", "created_at", "attempts", "expired", "dead_letter_pending", "last_error"},
			rows: [][]driver.Value{{int64(1), "e1", nil, "", []byte(`not json`), []byte("p"), time.Now(), int64(0), false, false, ""}}}
	}
	if _, err := q.due(ctx, "a", 1, time.Hour); err == nil {
		t.Fatal("bad headers read")
	}
	// The second statement of expire fails.
	calls := 0
	f.answer = func(string, []driver.NamedValue) reply {
		calls++
		if calls == 2 {
			return reply{err: boom}
		}
		return reply{affected: 1}
	}
	if _, err := q.expire(ctx, time.Hour); !errors.Is(err, boom) {
		t.Fatal(err)
	}
}

type ctxKey struct{}

func TestEnqueueInjectsHeadersFromTheContext(t *testing.T) {
	f := &fakeDB{}
	q := newQueue(t, f, QueueConfig{Inject: func(ctx context.Context, h map[string]string) {
		if len(h) != 0 {
			t.Errorf("injected into %v", h)
		}
		h["traceparent"], h["tenant"] = ctx.Value(ctxKey{}).(string), "injected"
	}})
	ctx := context.WithValue(t.Context(), ctxKey{}, "00-trace")
	own := map[string]string{"tenant": "own"}
	if err := q.Enqueue(ctx, nil, Event{Tenant: "t", Headers: own}, Event{Tenant: "t"}); err != nil {
		t.Fatal(err)
	}
	if got := f.args[0][4].Value; got != `{"tenant":"own","traceparent":"00-trace"}` {
		t.Fatalf("stored %v", got)
	}
	if got := f.args[1][4].Value; got != `{"tenant":"injected","traceparent":"00-trace"}` {
		t.Fatalf("stored %v", got)
	}
	if len(own) != 1 {
		t.Fatalf("event headers changed: %v", own)
	}
}
