package hail

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"time"
)

// memStore is a store in memory that follows the queue's SQL, so that the
// dispatcher can be tested without a database.
type memStore struct {
	mu     sync.Mutex
	seq    int64
	events []*memEvent
	leases map[string]*memLease
	// fail makes the named method fail.
	fail map[string]error
	// calls counts the calls of each method.
	calls map[string]int
}

type memEvent struct {
	seq      int64
	event    Event
	attempts int
	created  time.Time
	due      time.Time
	lastErr  string
	pending  bool
}

type memLease struct {
	owner   string
	expires time.Time
	strikes int
}

func newMemStore() *memStore {
	return &memStore{leases: map[string]*memLease{}, fail: map[string]error{}, calls: map[string]int{}}
}

// enter locks the store and reports the failure set for method.
func (m *memStore) enter(method string) error {
	m.mu.Lock()
	m.calls[method]++
	return m.fail[method]
}

func (m *memStore) setFail(method string, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fail[method] = err
}

func (m *memStore) count(method string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls[method]
}

func (m *memStore) add(events ...Event) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	for _, e := range events {
		m.seq++
		due := now
		if last := m.last(e.Tenant, e.Key); e.Key != "" && last != nil && last.due.After(due) {
			due = last.due
		}
		e.CreatedAt = now
		m.events = append(m.events, &memEvent{seq: m.seq, event: e, created: now, due: due})
	}
}

func (m *memStore) last(tenant, key string) *memEvent {
	var last *memEvent
	for _, e := range m.events {
		if e.event.Tenant == tenant && e.event.Key == key {
			last = e
		}
	}
	return last
}

// snapshot returns copies of the events in the store.
func (m *memStore) snapshot() []memEvent {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]memEvent, len(m.events))
	for i, e := range m.events {
		out[i] = *e
	}
	return out
}

func (m *memStore) lease(tenant string) (memLease, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	l, ok := m.leases[tenant]
	if !ok {
		return memLease{}, false
	}
	return *l, true
}

func (m *memStore) head(w *memEvent) bool {
	if w.event.Key == "" {
		return true
	}
	for _, e := range m.events {
		if e.event.Tenant == w.event.Tenant && e.event.Key == w.event.Key && e.seq < w.seq {
			return false
		}
	}
	return true
}

func (m *memStore) dueOf(tenant string, now time.Time) []*memEvent {
	var due []*memEvent
	for _, e := range m.events {
		if e.event.Tenant == tenant && !e.due.After(now) && m.head(e) {
			due = append(due, e)
		}
	}
	slices.SortFunc(due, func(a, b *memEvent) int { return cmp.Or(a.due.Compare(b.due), cmp.Compare(a.seq, b.seq)) })
	return due
}

func (m *memStore) waiting(_ context.Context, limit int) ([]string, error) {
	defer m.mu.Unlock()
	if err := m.enter("waiting"); err != nil {
		return nil, err
	}
	now := time.Now()
	var tenants []string
	for _, e := range m.events {
		t := e.event.Tenant
		if slices.Contains(tenants, t) || len(m.dueOf(t, now)) == 0 {
			continue
		}
		if l, ok := m.leases[t]; ok && l.expires.After(now) {
			continue
		}
		tenants = append(tenants, t)
	}
	return tenants[:min(limit, len(tenants))], nil
}

func (m *memStore) claim(_ context.Context, tenant, owner string, lease time.Duration) (int, bool, error) {
	defer m.mu.Unlock()
	if err := m.enter("claim"); err != nil {
		return 0, false, err
	}
	now := time.Now()
	l, ok := m.leases[tenant]
	if !ok {
		l = &memLease{}
		m.leases[tenant] = l
	} else if l.expires.After(now) {
		return 0, false, nil
	}
	l.owner, l.expires = owner, now.Add(lease)
	return l.strikes, true, nil
}

func (m *memStore) hold(_ context.Context, tenant, owner string, lease time.Duration) (bool, error) {
	defer m.mu.Unlock()
	if err := m.enter("hold"); err != nil {
		return false, err
	}
	l, ok := m.leases[tenant]
	if !ok || l.owner != owner {
		return false, nil
	}
	l.expires = time.Now().Add(lease)
	return true, nil
}

func (m *memStore) release(_ context.Context, tenant, owner string, rest time.Duration, strike bool) error {
	defer m.mu.Unlock()
	if err := m.enter("release"); err != nil {
		return err
	}
	l, ok := m.leases[tenant]
	if !ok || l.owner != owner {
		return nil
	}
	if rest <= 0 {
		delete(m.leases, tenant)
		return nil
	}
	l.expires = time.Now().Add(rest)
	if strike {
		l.strikes++
	}
	return nil
}

func (m *memStore) due(_ context.Context, tenant string, limit int, lifetime time.Duration) ([]queued, error) {
	defer m.mu.Unlock()
	if err := m.enter("due"); err != nil {
		return nil, err
	}
	now := time.Now()
	var out []queued
	for _, e := range m.dueOf(tenant, now) {
		if len(out) == limit {
			break
		}
		out = append(out, queued{seq: e.seq, event: e.event, attempts: e.attempts, pending: e.pending, lastError: e.lastErr, expired: !e.created.After(now.Add(-lifetime))})
	}
	return out, nil
}

func (m *memStore) remove(_ context.Context, seq int64) error {
	defer m.mu.Unlock()
	if err := m.enter("remove"); err != nil {
		return err
	}
	m.events = slices.DeleteFunc(m.events, func(e *memEvent) bool { return e.seq == seq })
	return nil
}

func (m *memStore) postpone(_ context.Context, w queued, wait time.Duration, cause string) error {
	defer m.mu.Unlock()
	if err := m.enter("postpone"); err != nil {
		return err
	}
	due := time.Now().Add(wait)
	for _, e := range m.events {
		switch {
		case e.seq == w.seq:
			e.attempts++
			e.lastErr = cause
			e.pending = w.pending
			e.due = due
		case w.event.Key != "" && e.event.Tenant == w.event.Tenant && e.event.Key == w.event.Key && e.seq > w.seq:
			e.due = due
		}
	}
	return nil
}

func (m *memStore) expire(_ context.Context, age time.Duration) (int64, error) {
	defer m.mu.Unlock()
	if err := m.enter("expire"); err != nil {
		return 0, err
	}
	cutoff := time.Now().Add(-age)
	before := len(m.events)
	m.events = slices.DeleteFunc(m.events, func(e *memEvent) bool { return !e.created.After(cutoff) })
	return int64(before - len(m.events)), nil
}
