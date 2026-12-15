package alertmanager

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/luminyra/hail"
	"github.com/luminyra/hail/bot"
)

const firing = `{
  "version": "4",
  "groupKey": "{}:{alertname=\"HighLatency\"}",
  "truncatedAlerts": 0,
  "status": "firing",
  "receiver": "chat",
  "groupLabels": {"alertname": "HighLatency"},
  "commonLabels": {"alertname": "HighLatency", "job": "api"},
  "commonAnnotations": {},
  "externalURL": "http://alertmanager:9093",
  "alerts": [
    {"status": "firing", "labels": {"alertname": "HighLatency", "job": "api", "instance": "a:9090", "severity": "warning"},
     "annotations": {"summary": "p99 over 1s on a", "description": "p99 is 1.4s"},
     "startsAt": "2026-12-15T10:00:00Z", "endsAt": "0001-01-01T00:00:00Z",
     "generatorURL": "http://prometheus:9090/graph?g0.expr=x", "fingerprint": "aa"},
    {"status": "firing", "labels": {"alertname": "HighLatency", "job": "api", "instance": "b:9090", "severity": "critical"},
     "annotations": {"summary": "p99 over 1s on b"},
     "startsAt": "2026-12-15T10:01:00Z", "endsAt": "0001-01-01T00:00:00Z",
     "generatorURL": "http://prometheus:9090/graph?g0.expr=x", "fingerprint": "bb"},
    {"status": "resolved", "labels": {"alertname": "HighLatency", "job": "api", "instance": "c:9090", "severity": "critical"},
     "annotations": {"summary": "p99 over 1s on c"},
     "startsAt": "2026-12-15T09:00:00Z", "endsAt": "2026-12-15T09:30:00Z",
     "generatorURL": "http://prometheus:9090/graph?g0.expr=x", "fingerprint": "cc"}
  ]
}`

func parse(t *testing.T, s string) Message {
	t.Helper()
	m, err := Parse([]byte(s))
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestGroup(t *testing.T) {
	m := parse(t, firing)
	a := Group(m)
	if a.Type != TypeFiring || a.Resolved || a.Severity != bot.Critical || a.Title != "HighLatency (2 firing, 1 resolved)" ||
		a.Link != "http://alertmanager:9093" || a.Time != m.Alerts[1].StartsAt {
		t.Errorf("%+v", a)
	}
	want := "- p99 over 1s on a: p99 is 1.4s (instance=a:9090)\n- p99 over 1s on b (instance=b:9090)\n- p99 over 1s on c (instance=c:9090) [resolved]"
	if a.Text != want {
		t.Errorf("text\n%s", a.Text)
	}
	if len(a.Fields) != 1 || a.Fields[0] != (bot.Field{Name: "job", Value: "api"}) {
		t.Errorf("fields %v", a.Fields)
	}

	m.Status = "resolved"
	for i := range m.Alerts {
		m.Alerts[i].Status = "resolved"
	}
	m.CommonLabels["severity"] = "critical"
	m.TruncatedAlerts = 2
	a = Group(m)
	if a.Type != TypeResolved || !a.Resolved || a.Title != "HighLatency (5 resolved)" || !strings.HasSuffix(a.Text, "… and 2 more") ||
		a.Severity != bot.Critical || strings.Contains(a.Text, "[resolved]") {
		t.Errorf("%+v", a)
	}

	m = parse(t, firing)
	m.Alerts = m.Alerts[:2]
	m.CommonAnnotations["summary"] = "API slow"
	if a := Group(m); a.Title != "API slow (2 firing)" {
		t.Errorf("%s", a.Title)
	}
}

func TestSingle(t *testing.T) {
	m := parse(t, firing)
	m.Alerts = m.Alerts[:1]
	a := Group(m)
	if a.Title != "p99 over 1s on a" || a.Text != "p99 is 1.4s" || a.Severity != bot.Warning || a.Link != m.Alerts[0].GeneratorURL ||
		len(a.Fields) != 2 || a.Fields[0].Name != "instance" || a.Data == nil {
		t.Errorf("%+v", a)
	}
	r := m.Alerts[0]
	r.Status = "resolved"
	r.Annotations = map[string]string{"summary": "s"}
	r.EndsAt = r.StartsAt.Add(5)
	if a := Single(m, r); !a.Resolved || a.Type != TypeResolved || a.Text != "HighLatency" || a.Time != r.EndsAt {
		t.Errorf("%+v", a)
	}
	if a := Single(m, Alert{}); a.Title != "alert" || a.Text != "" {
		t.Errorf("%+v", a)
	}
	// Many labels are cut to ten fields.
	labels := map[string]string{}
	for k := range strings.SplitSeq("a b c d e f g h i j k l", " ") {
		labels[k] = k
	}
	if a := Single(m, Alert{Labels: labels}); len(a.Fields) != 10 {
		t.Errorf("%d fields", len(a.Fields))
	}
}

func TestParse(t *testing.T) {
	if _, err := Parse([]byte(`{"version":"3"}`)); err == nil {
		t.Error("version 3")
	}
	if _, err := Parse([]byte(`nope`)); err == nil {
		t.Error("not JSON")
	}
}

type queue struct {
	events []hail.Event
	err    error
}

func (q *queue) Enqueue(_ context.Context, _ *sql.Tx, events ...hail.Event) error {
	if q.err != nil {
		return q.err
	}
	q.events = append(q.events, events...)
	return nil
}

func TestReceiver(t *testing.T) {
	q := &queue{}
	rc := &Receiver{Queue: q, Source: "prod", Token: "tok", MaxBody: 1 << 14,
		Targets: []Target{{Tenant: "ops", Format: bot.Feishu}, {Tenant: "hook", Format: bot.Standard}}}
	post := func(method, auth, body string) int {
		req := httptest.NewRequest(method, "/alertmanager", strings.NewReader(body))
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		w := httptest.NewRecorder()
		rc.ServeHTTP(w, req)
		return w.Code
	}
	if code := post(http.MethodPost, "Bearer tok", firing); code != 200 {
		t.Fatalf("code %d", code)
	}
	if len(q.events) != 2 {
		t.Fatalf("%d events", len(q.events))
	}
	feishu, std := q.events[0], q.events[1]
	if feishu.Tenant != "ops" || feishu.Type != TypeFiring || feishu.Key != `{}:{alertname="HighLatency"}` ||
		feishu.Headers[bot.HeaderFormat] != "feishu" || !strings.Contains(string(feishu.Payload), "[prod] HighLatency (2 firing, 1 resolved)") ||
		!strings.Contains(string(feishu.Payload), `"template":"red"`) {
		t.Errorf("feishu %+v %s", feishu, feishu.Payload)
	}
	var payload struct {
		Type string  `json:"type"`
		Data Message `json:"data"`
	}
	if err := json.Unmarshal(std.Payload, &payload); err != nil || payload.Type != TypeFiring || len(payload.Data.Alerts) != 3 || std.Tenant != "hook" {
		t.Errorf("standard %s %v", std.Payload, err)
	}

	q.events = nil
	rc.Split = true
	if code := post(http.MethodPost, "Bearer tok", firing); code != 200 || len(q.events) != 6 {
		t.Fatalf("split: %d, %d events", code, len(q.events))
	}

	for _, c := range []struct {
		method, auth, body string
		code               int
	}{
		{http.MethodGet, "Bearer tok", "", 405},
		{http.MethodPost, "", firing, 401},
		{http.MethodPost, "Bearer nope", firing, 401},
		{http.MethodPost, "Bearer tok", `{"version":"3"}`, 400},
		{http.MethodPost, "Bearer tok", strings.Repeat(" ", 1<<15), 413},
	} {
		if code := post(c.method, c.auth, c.body); code != c.code {
			t.Errorf("%s %q: %d, want %d", c.method, c.auth, code, c.code)
		}
	}

	q.err = errors.New("down")
	if code := post(http.MethodPost, "Bearer tok", firing); code != 500 {
		t.Errorf("queue down: %d", code)
	}
	rc.Targets = []Target{{Tenant: "x", Format: "fax"}}
	if code := post(http.MethodPost, "Bearer tok", firing); code != 500 {
		t.Errorf("bad format: %d", code)
	}
	// No targets, nothing queued.
	q.err = nil
	rc.Targets = nil
	if code := post(http.MethodPost, "Bearer tok", firing); code != 200 {
		t.Errorf("no targets: %d", code)
	}
}

type failingBody struct{}

func (failingBody) Read([]byte) (int, error) { return 0, errors.New("broken") }

func TestReceiverReadError(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/", failingBody{})
	w := httptest.NewRecorder()
	(&Receiver{Queue: &queue{}, AllowUnauthenticated: true}).ServeHTTP(w, req)
	if w.Code != 400 {
		t.Errorf("%d", w.Code)
	}
}

func TestReceiverRequiresToken(t *testing.T) {
	rc := Receiver{Queue: &queue{}, Targets: []Target{{Tenant: "ops", Format: bot.Feishu}}}
	w := httptest.NewRecorder()
	rc.ServeHTTP(w, httptest.NewRequest("POST", "/", strings.NewReader(firing)))
	if w.Code != 401 {
		t.Errorf("anonymous status %d", w.Code)
	}
}
