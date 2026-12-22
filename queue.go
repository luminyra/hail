package hail

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"
	"uuid"
)

// DefaultTable is the table of a Queue whose config names none. Its leases
// are kept in the table of the same name followed by _leases.
const DefaultTable = "hail_events"

var tableName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$`)

// QueueConfig says where a Queue keeps events.
type QueueConfig struct {
	// Table is the events table, and the prefix of its leases table. It may
	// be qualified by a schema, as in "chat.webhooks", and must consist of
	// ASCII letters, digits and underscores; it is not quoted. Empty means
	// DefaultTable.
	Table string
	// TxOf finds the transaction a context carries, such as the TxOf method
	// of github.com/luminyra/cask, for Enqueue called without one.
	TxOf func(context.Context) *sql.Tx
	// Accept, when set, is asked about each event before it is enqueued, in
	// the transaction that enqueues it; an event it refuses is left out.
	// Use it to enqueue nothing for a tenant without an endpoint, or for an
	// event type no endpoint of the tenant takes.
	Accept func(ctx context.Context, tx *sql.Tx, e Event) (bool, error)
	// Inject, when set, adds headers from the context of Enqueue to each
	// event it stores, such as the trace context of the request that made
	// the change, for DispatcherConfig.Extract to continue during delivery.
	// It writes into an empty map, as an OpenTelemetry propagator does into
	// a propagation.MapCarrier; the event's own Headers win over what it
	// writes.
	Inject func(ctx context.Context, headers map[string]string)
}

// Queue keeps events in a PostgreSQL table, through database/sql, until a
// Dispatcher delivers them. Events are enqueued in the transaction that makes
// the change they tell of, so that none is sent for a change rolled back and
// none is lost for one committed. It is safe for concurrent use.
type Queue struct {
	db     *sql.DB
	cfg    QueueConfig
	leases string
	schema []string
	lock   string
	insert string
}

// NewQueue keeps events in db, in the tables cfg names. Create them with
// CreateTables, or add Schema to your migrations.
func NewQueue(db *sql.DB, cfg QueueConfig) (*Queue, error) {
	if db == nil {
		return nil, errors.New("hail: nil database")
	}
	cfg.Table = cmp.Or(cfg.Table, DefaultTable)
	if !tableName.MatchString(cfg.Table) {
		return nil, fmt.Errorf("hail: invalid table name %q", cfg.Table)
	}
	q := &Queue{db: db, cfg: cfg, leases: cfg.Table + "_leases", schema: Schema(cfg.Table)}
	q.lock = `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`
	// Behind one that waits for a retry, an event of its key waits with it.
	q.insert = q.sql(`INSERT INTO {events} (id, tenant, order_key, event_type, headers, payload, due_at)
		VALUES ($1, $2, $3, $4, $5, $6, GREATEST(now(),
			(SELECT due_at FROM {events} WHERE tenant = $2 AND order_key = $3 ORDER BY seq DESC LIMIT 1)))`)
	return q, nil
}

// Schema returns the idempotent DDL of a queue's tables, one statement per
// element, for PostgreSQL. Empty table means DefaultTable.
func Schema(table string) []string {
	table = cmp.Or(table, DefaultTable)
	_, base, ok := strings.Cut(table, ".")
	if !ok {
		base = table
	}
	return []string{
		// Events not yet accepted, committed with the changes they tell of.
		// Those of one tenant's key are sent in the order of seq.
		`CREATE TABLE IF NOT EXISTS ` + table + ` (
	seq        BIGINT      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	id         TEXT        NOT NULL,
	tenant     TEXT        NOT NULL,
	order_key  TEXT        NULL,
	event_type TEXT        NOT NULL DEFAULT '',
	headers    JSONB       NOT NULL DEFAULT '{}',
	payload    BYTEA       NOT NULL,
	created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
	attempts   INTEGER     NOT NULL DEFAULT 0,
	due_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
	last_error TEXT        NULL,
	-- A failed dead-letter write, retried without sending the event again.
	dead_letter_pending BOOLEAN NOT NULL DEFAULT false
)`,
		`CREATE INDEX IF NOT EXISTS ` + base + `_due ON ` + table + ` (tenant, due_at, seq)`,
		`CREATE INDEX IF NOT EXISTS ` + base + `_key ON ` + table + ` (tenant, order_key, seq)`,
		// Which dispatcher sends a tenant's events, and until when. A
		// failing endpoint's lease is left to run, which leaves it alone for
		// longer after each round it accepts nothing.
		`CREATE TABLE IF NOT EXISTS ` + table + `_leases (
	tenant     TEXT        PRIMARY KEY,
	owner      TEXT        NOT NULL,
	expires_at TIMESTAMPTZ NOT NULL,
	strikes    INTEGER     NOT NULL DEFAULT 0
)`,
	}
}

// Schema returns the DDL of this queue's tables.
func (q *Queue) Schema() []string { return slices.Clone(q.schema) }

// CreateTables creates the queue's tables and indexes if they do not exist.
func (q *Queue) CreateTables(ctx context.Context) error {
	for _, stmt := range q.schema {
		if _, err := q.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("hail: create tables: %w", err)
		}
	}
	return nil
}

// sql names the queue's tables in query.
func (q *Queue) sql(query string) string {
	return strings.NewReplacer("{events}", q.cfg.Table, "{leases}", q.leases).Replace(query)
}

// Enqueue adds events to the queue in tx, or, when tx is nil, in the
// transaction QueueConfig.TxOf finds in ctx, or else in a transaction of its
// own. They are delivered once it commits.
//
// The events of one tenant's key are delivered in the order their
// transactions commit: enqueueing one locks its key until the transaction
// ends. Enqueue takes the locks of its events in one order; a transaction
// that calls Enqueue more than once should do so for keys in a consistent
// order, so that two of them cannot deadlock.
func (q *Queue) Enqueue(ctx context.Context, tx *sql.Tx, events ...Event) error {
	if len(events) == 0 {
		return nil
	}
	for _, e := range events {
		if e.Tenant == "" {
			return errors.New("hail: event without a tenant")
		}
	}
	if tx == nil && q.cfg.TxOf != nil {
		tx = q.cfg.TxOf(ctx)
	}
	if tx != nil {
		return q.enqueue(ctx, tx, events)
	}
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("hail: enqueue: %w", err)
	}
	if err := q.enqueue(ctx, tx, events); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("hail: enqueue: %w", err)
	}
	return nil
}

func (q *Queue) enqueue(ctx context.Context, tx *sql.Tx, events []Event) error {
	accepted := make([]Event, 0, len(events))
	for _, e := range events {
		if q.cfg.Accept != nil {
			ok, err := q.cfg.Accept(ctx, tx, e)
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
		}
		accepted = append(accepted, e)
	}
	// Held until the transaction ends, so that a later event of a key is
	// not committed, and sent, before an earlier one.
	var locks []string
	for _, e := range accepted {
		if e.Key != "" {
			locks = append(locks, q.cfg.Table+"|"+e.Tenant+"|"+e.Key)
		}
	}
	slices.Sort(locks)
	for _, lock := range slices.Compact(locks) {
		if _, err := tx.ExecContext(ctx, q.lock, lock); err != nil {
			return fmt.Errorf("hail: enqueue: %w", err)
		}
	}
	for _, e := range accepted {
		fields := e.Headers
		if q.cfg.Inject != nil {
			fields = make(map[string]string, len(e.Headers))
			q.cfg.Inject(ctx, fields)
			maps.Copy(fields, e.Headers)
		}
		headers := []byte("{}")
		if len(fields) > 0 {
			headers, _ = json.Marshal(fields) // a map of strings always encodes
		}
		id := cmp.Or(e.ID, uuid.NewV7().String())
		payload := e.Payload
		if payload == nil {
			payload = []byte{}
		}
		var key sql.NullString
		if e.Key != "" {
			key = sql.NullString{String: e.Key, Valid: true}
		}
		if _, err := tx.ExecContext(ctx, q.insert, id, e.Tenant, key, e.Type, string(headers), payload); err != nil {
			return fmt.Errorf("hail: enqueue: %w", err)
		}
	}
	return nil
}

// Purge drops the events of a tenant, such as one deleted, and returns how
// many.
func (q *Queue) Purge(ctx context.Context, tenant string) (int64, error) {
	result, err := q.db.ExecContext(ctx, q.sql(`DELETE FROM {events} WHERE tenant = $1`), tenant)
	if err != nil {
		return 0, fmt.Errorf("hail: purge: %w", err)
	}
	return result.RowsAffected()
}

// queued is an event due to be sent.
type queued struct {
	seq      int64
	event    Event
	attempts int
	// expired is set on one that is too old to be tried again.
	expired   bool
	pending   bool
	lastError string
}

// store is what a Dispatcher needs of a queue.
type store interface {
	waiting(ctx context.Context, limit int) ([]string, error)
	claim(ctx context.Context, tenant, owner string, lease time.Duration) (strikes int, ok bool, err error)
	hold(ctx context.Context, tenant, owner string, lease time.Duration) (bool, error)
	release(ctx context.Context, tenant, owner string, rest time.Duration, strike bool) error
	due(ctx context.Context, tenant string, limit int, lifetime time.Duration) ([]queued, error)
	remove(ctx context.Context, seq int64) error
	postpone(ctx context.Context, w queued, wait time.Duration, cause string) error
	expire(ctx context.Context, age time.Duration) (int64, error)
}

// head holds for an event w whose turn it is: none of its key is older.
const head = `(w.order_key IS NULL OR NOT EXISTS (
	SELECT 1 FROM {events} e WHERE e.tenant = w.tenant AND e.order_key = w.order_key AND e.seq < w.seq))`

// waiting returns, in random order, up to limit tenants that have events to
// send now and that no one is sending. The tenants that have events are
// found by skipping through the index, one step per tenant, and each one's
// due events are looked for in the index of those due, which a subquery that
// yields a value, unlike EXISTS, is sure to use.
func (q *Queue) waiting(ctx context.Context, limit int) ([]string, error) {
	rows, err := q.db.QueryContext(ctx, q.sql(`
		WITH RECURSIVE tenants (tenant) AS (
			(SELECT tenant FROM {events} ORDER BY tenant LIMIT 1)
			UNION ALL
			SELECT (SELECT e.tenant FROM {events} e WHERE e.tenant > t.tenant ORDER BY e.tenant LIMIT 1)
			FROM tenants t WHERE t.tenant IS NOT NULL
		)
		SELECT t.tenant FROM tenants t
		WHERE t.tenant IS NOT NULL
		  AND NOT EXISTS (SELECT 1 FROM {leases} l WHERE l.tenant = t.tenant AND l.expires_at > now())
		  AND (SELECT w.seq FROM {events} w WHERE w.tenant = t.tenant AND w.due_at <= now() AND `+head+`
		       ORDER BY w.due_at, w.seq LIMIT 1) IS NOT NULL
		ORDER BY random() LIMIT $1`), limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var tenants []string
	for rows.Next() {
		var t string
		if err := rows.Scan(&t); err != nil {
			return nil, err
		}
		tenants = append(tenants, t)
	}
	return tenants, rows.Err()
}

// claim takes the sending of a tenant's events for owner, unless another
// holds it, and returns how many rounds in a row accepted nothing.
func (q *Queue) claim(ctx context.Context, tenant, owner string, lease time.Duration) (int, bool, error) {
	var strikes int
	err := q.db.QueryRowContext(ctx, q.sql(`
		INSERT INTO {leases} AS l (tenant, owner, expires_at)
		VALUES ($1, $2, now() + $3::bigint * interval '1 microsecond')
		ON CONFLICT (tenant) DO UPDATE SET owner = excluded.owner, expires_at = excluded.expires_at
		WHERE l.expires_at <= now()
		RETURNING l.strikes`), tenant, owner, lease.Microseconds()).Scan(&strikes)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	return strikes, err == nil, err
}

// hold extends owner's lease to lease from now, and reports whether owner
// still had it.
func (q *Queue) hold(ctx context.Context, tenant, owner string, lease time.Duration) (bool, error) {
	return q.changed(ctx, q.sql(`
		UPDATE {leases} SET expires_at = now() + $3::bigint * interval '1 microsecond'
		WHERE tenant = $1 AND owner = $2`), tenant, owner, lease.Microseconds())
}

// release gives up owner's lease, or, when rest is positive, leaves it to run
// for rest, during which no one sends the tenant's events. strike counts a
// round that accepted nothing; a lease given up forgets the count.
func (q *Queue) release(ctx context.Context, tenant, owner string, rest time.Duration, strike bool) error {
	if rest <= 0 {
		_, err := q.db.ExecContext(ctx, q.sql(`DELETE FROM {leases} WHERE tenant = $1 AND owner = $2`), tenant, owner)
		return err
	}
	_, err := q.db.ExecContext(ctx, q.sql(`
		UPDATE {leases} SET expires_at = now() + $3::bigint * interval '1 microsecond',
			strikes = CASE WHEN $4 THEN strikes + 1 ELSE strikes END
		WHERE tenant = $1 AND owner = $2`), tenant, owner, rest.Microseconds(), strike)
	return err
}

func (q *Queue) changed(ctx context.Context, query string, args ...any) (bool, error) {
	result, err := q.db.ExecContext(ctx, query, args...)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n == 1, err
}

// due returns up to limit of a tenant's events to send now, those longest
// due first, so that the ones tried again take turns with new ones, and at
// most one of a key.
func (q *Queue) due(ctx context.Context, tenant string, limit int, lifetime time.Duration) ([]queued, error) {
	rows, err := q.db.QueryContext(ctx, q.sql(`
		SELECT seq, id, order_key, event_type, headers, payload, created_at, attempts,
		       created_at <= now() - $3::bigint * interval '1 microsecond' AS expired, dead_letter_pending, coalesce(last_error, '')
		FROM {events} w
		WHERE tenant = $1 AND due_at <= now() AND `+head+`
		ORDER BY due_at, seq LIMIT $2`), tenant, limit, lifetime.Microseconds())
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var due []queued
	for rows.Next() {
		w := queued{event: Event{Tenant: tenant}}
		var key sql.NullString
		var headers []byte
		if err := rows.Scan(&w.seq, &w.event.ID, &key, &w.event.Type, &headers, &w.event.Payload,
			&w.event.CreatedAt, &w.attempts, &w.expired, &w.pending, &w.lastError); err != nil {
			return nil, err
		}
		w.event.Key = key.String
		if err := json.Unmarshal(headers, &w.event.Headers); err != nil {
			return nil, fmt.Errorf("hail: headers of event %s: %w", w.event.ID, err)
		}
		if len(w.event.Headers) == 0 {
			w.event.Headers = nil
		}
		due = append(due, w)
	}
	return due, rows.Err()
}

// remove forgets an event that was accepted or is given up.
func (q *Queue) remove(ctx context.Context, seq int64) error {
	_, err := q.db.ExecContext(ctx, q.sql(`DELETE FROM {events} WHERE seq = $1`), seq)
	return err
}

// postpone counts a failed attempt at w and makes it due after wait, and with
// it the later ones of its key: none can go before it, and one that is due
// costs every look for work. The receiver may have written part of cause, so
// it is stored as text that PostgreSQL takes: a refused statement would leave
// the attempt uncounted and the event sent again without backoff.
func (q *Queue) postpone(ctx context.Context, w queued, wait time.Duration, cause string) error {
	var key sql.NullString
	if w.event.Key != "" {
		key = sql.NullString{String: w.event.Key, Valid: true}
	}
	_, err := q.db.ExecContext(ctx, q.sql(`
		UPDATE {events} SET
			attempts = attempts + CASE WHEN seq = $1 THEN 1 ELSE 0 END,
			dead_letter_pending = CASE WHEN seq = $1 THEN $6 ELSE dead_letter_pending END,
 last_error = CASE WHEN seq = $1 THEN $5 ELSE last_error END,
			due_at = now() + $2::bigint * interval '1 microsecond'
		WHERE seq = $1 OR (tenant = $3 AND order_key = $4 AND seq > $1)`),
		w.seq, wait.Microseconds(), w.event.Tenant, key, storable(cause), w.pending)
	return err
}

// storable returns s as a TEXT column takes it: invalid UTF-8 is replaced
// with U+FFFD and NUL left out.
func storable(s string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(s, "\uFFFD"), "\x00", "")
}

// expire forgets the events older than age and the leases that ran out that
// long ago, and returns how many events.
func (q *Queue) expire(ctx context.Context, age time.Duration) (int64, error) {
	result, err := q.db.ExecContext(ctx, q.sql(`DELETE FROM {events} WHERE created_at <= now() - $1::bigint * interval '1 microsecond'`),
		age.Microseconds())
	if err != nil {
		return 0, err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return 0, err
	}
	_, err = q.db.ExecContext(ctx, q.sql(`DELETE FROM {leases} WHERE expires_at <= now() - $1::bigint * interval '1 microsecond'`),
		age.Microseconds())
	return n, err
}
