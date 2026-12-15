// Package alertmanager receives the webhooks of Prometheus Alertmanager and
// queues them as chat bot messages with hail, so that they are delivered
// with hail's retries, ordering and dead letters.
//
// A [Receiver] is an http.Handler for an Alertmanager webhook_config. It
// reads each notification (payload version 4), maps it to a bot.Alert,
// one per group or, with Split, one per alert, and enqueues it rendered
// for each of its [Target] endpoints. Grouping, inhibition and silences
// stay in Alertmanager.
package alertmanager

import (
	"cmp"
	"context"
	"crypto/subtle"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/luminyra/hail"
	"github.com/luminyra/hail/bot"
)

// Version is the webhook payload version Receiver reads.
const Version = "4"

// DefaultMaxBody is how large a notification Receiver reads unless told
// otherwise.
const DefaultMaxBody = 4 << 20

// The event types of the alerts, for hail.Endpoint.Types.
const (
	TypeFiring   = "alertmanager.firing"
	TypeResolved = "alertmanager.resolved"
)

// Message is a notification of Alertmanager's webhook receiver: one group
// of alerts.
type Message struct {
	Version           string            `json:"version"`
	GroupKey          string            `json:"groupKey"`
	TruncatedAlerts   int               `json:"truncatedAlerts"`
	Status            string            `json:"status"`
	Receiver          string            `json:"receiver"`
	GroupLabels       map[string]string `json:"groupLabels"`
	CommonLabels      map[string]string `json:"commonLabels"`
	CommonAnnotations map[string]string `json:"commonAnnotations"`
	ExternalURL       string            `json:"externalURL"`
	Alerts            []Alert           `json:"alerts"`
}

// Alert is one alert of a Message.
type Alert struct {
	Status       string            `json:"status"`
	Labels       map[string]string `json:"labels"`
	Annotations  map[string]string `json:"annotations"`
	StartsAt     time.Time         `json:"startsAt"`
	EndsAt       time.Time         `json:"endsAt"`
	GeneratorURL string            `json:"generatorURL"`
	Fingerprint  string            `json:"fingerprint"`
}

// Resolved reports whether the alert is over.
func (a Alert) Resolved() bool { return a.Status == "resolved" }

// name is what an alert is called: its summary, else its alertname.
func (a Alert) name() string {
	return cmp.Or(a.Annotations["summary"], a.Labels["alertname"], "alert")
}

// Parse reads a notification and checks its version.
func Parse(body []byte) (Message, error) {
	var m Message
	if err := json.Unmarshal(body, &m); err != nil {
		return Message{}, errors.New("alertmanager: the body is not a webhook notification")
	}
	if m.Version != Version {
		return Message{}, fmt.Errorf("alertmanager: payload version %q, want %q", m.Version, Version)
	}
	return m, nil
}

// hidden are labels every alert of a rule shares, or that the message
// shows otherwise, which are not listed as fields.
var hidden = map[string]bool{"alertname": true, "severity": true}

// maxFields bounds the labels shown as fields.
const maxFields = 10

func fields(labels map[string]string) []bot.Field {
	var out []bot.Field
	for _, k := range slices.Sorted(maps.Keys(labels)) {
		if hidden[k] || len(out) == maxFields {
			continue
		}
		out = append(out, bot.Field{Name: k, Value: labels[k]})
	}
	return out
}

func typeOf(resolved bool) string {
	if resolved {
		return TypeResolved
	}
	return TypeFiring
}

// Single maps one alert to a bot.Alert: its summary (or alertname) as the
// title, description as the text, labels.severity as the severity, its
// other labels as fields, and generatorURL as the link.
func Single(m Message, a Alert) bot.Alert {
	at := a.StartsAt
	if a.Resolved() {
		at = a.EndsAt
	}
	text := a.Annotations["description"]
	if text == "" && a.Annotations["summary"] != "" && a.Labels["alertname"] != "" {
		text = a.Labels["alertname"]
	}
	return bot.Alert{
		Type:     typeOf(a.Resolved()),
		Title:    a.name(),
		Text:     text,
		Severity: bot.ParseSeverity(a.Labels["severity"]),
		Resolved: a.Resolved(),
		Fields:   fields(a.Labels),
		Link:     a.GeneratorURL,
		LinkText: "Source",
		Time:     at,
		Data: map[string]any{"receiver": m.Receiver, "groupKey": m.GroupKey, "externalURL": m.ExternalURL,
			"alert": a},
	}
}

// Group maps a notification to one bot.Alert: its common summary, else
// its alertname, with the count of firing and resolved alerts, as the
// title; the most urgent severity of its firing alerts; a line per alert as
// the text; the common labels as fields; and the generatorURL of a lone
// alert, else Alertmanager's URL, as the link. A notification is resolved
// when all of its alerts are.
func Group(m Message) bot.Alert {
	if len(m.Alerts) == 1 && m.TruncatedAlerts == 0 {
		a := Single(m, m.Alerts[0])
		a.Data = m
		return a
	}
	resolved := m.Status == "resolved"
	var firing, over int
	severity := bot.Info
	var lines []string
	var at time.Time
	for _, a := range m.Alerts {
		when := a.StartsAt
		if a.Resolved() {
			over++
			when = a.EndsAt
		} else {
			firing++
			severity = severity.Max(bot.ParseSeverity(a.Labels["severity"]))
		}
		if when.After(at) {
			at = when
		}
		line := "- " + a.name()
		if d := a.Annotations["description"]; d != "" {
			line += ": " + d
		}
		if extra := fields(only(a.Labels, m.CommonLabels)); len(extra) > 0 {
			var kv []string
			for _, f := range extra {
				kv = append(kv, f.Name+"="+f.Value)
			}
			line += " (" + strings.Join(kv, ", ") + ")"
		}
		if a.Resolved() && !resolved {
			line += " [resolved]"
		}
		lines = append(lines, line)
	}
	if m.TruncatedAlerts > 0 {
		lines = append(lines, fmt.Sprintf("… and %d more", m.TruncatedAlerts))
	}
	if firing == 0 {
		severity = bot.ParseSeverity(m.CommonLabels["severity"])
	}
	title := cmp.Or(m.CommonAnnotations["summary"], m.CommonLabels["alertname"], m.GroupLabels["alertname"], "Alerts")
	switch {
	case resolved:
		title += fmt.Sprintf(" (%d resolved)", over+m.TruncatedAlerts)
	case over == 0:
		title += fmt.Sprintf(" (%d firing)", firing+m.TruncatedAlerts)
	default:
		title += fmt.Sprintf(" (%d firing, %d resolved)", firing, over)
	}
	return bot.Alert{
		Type:     typeOf(resolved),
		Title:    title,
		Text:     strings.Join(lines, "\n"),
		Severity: severity,
		Resolved: resolved,
		Fields:   fields(m.CommonLabels),
		Link:     m.ExternalURL,
		LinkText: "Alertmanager",
		Time:     at,
		Data:     m,
	}
}

// only returns the labels of l that are not in common.
func only(l, common map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range l {
		if _, ok := common[k]; !ok {
			out[k] = v
		}
	}
	return out
}

// Target is an endpoint the alerts go to: a hail tenant, whose endpoint the
// dispatcher's Resolver finds, and the format to render for it.
type Target struct {
	Tenant string
	Format bot.Format
}

// Enqueuer stores events, as *hail.Queue does.
type Enqueuer interface {
	Enqueue(ctx context.Context, tx *sql.Tx, events ...hail.Event) error
}

// Receiver is the http.Handler of an Alertmanager webhook_config. It
// answers 200 once a notification is queued for every target, 400 for a
// body that is no version 4 notification, 401 without the Token, 405 to
// anything but POST, 413 for a body over MaxBody, and 500 when the queue
// fails, which Alertmanager retries.
type Receiver struct {
	// Queue stores the events, all of a notification in one transaction.
	Queue Enqueuer
	// Targets are the endpoints each alert goes to.
	Targets []Target
	// Source, when set, prefixes each title in brackets, such as
	// [alertmanager] or a cluster's name.
	Source string
	// Split sends one message per alert rather than one per notification.
	// Mind the bots' rate limits.
	Split bool
	// Token is required as a bearer token, as Alertmanager's
	// http_config.authorization sends it.
	Token string
	// AllowUnauthenticated explicitly permits a missing Token.
	AllowUnauthenticated bool
	// MaxBody bounds the body. Zero means DefaultMaxBody.
	MaxBody int64
	// Logger logs refused and failed notifications, never their content.
	// Nil means slog.Default().
	Logger *slog.Logger
}

// ServeHTTP queues a notification.
func (rc *Receiver) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	logger := cmp.Or(rc.Logger, slog.Default())
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if rc.Token == "" && !rc.AllowUnauthenticated {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if rc.Token != "" {
		got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || subtle.ConstantTimeCompare([]byte(got), []byte(rc.Token)) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, cmp.Or(rc.MaxBody, DefaultMaxBody)))
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			http.Error(w, "body too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "cannot read the body", http.StatusBadRequest)
		return
	}
	m, err := Parse(body)
	if err != nil {
		logger.WarnContext(r.Context(), "alertmanager notification refused", slog.Any("error", err))
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	events, err := rc.Events(m)
	if err != nil {
		logger.ErrorContext(r.Context(), "cannot render an alertmanager notification", slog.Any("error", err))
		http.Error(w, "cannot render the alerts", http.StatusInternalServerError)
		return
	}
	if len(events) > 0 {
		if err := rc.Queue.Enqueue(r.Context(), nil, events...); err != nil {
			logger.ErrorContext(r.Context(), "cannot queue an alertmanager notification",
				slog.String("receiver", m.Receiver), slog.Any("error", err))
			http.Error(w, "cannot queue the alerts", http.StatusInternalServerError)
			return
		}
	}
	w.WriteHeader(http.StatusOK)
}

// Events renders a notification for every target: one event per target,
// or one per alert and target with Split, keyed by the group so that a
// group's messages arrive in order.
func (rc *Receiver) Events(m Message) ([]hail.Event, error) {
	var alerts []bot.Alert
	if rc.Split {
		for _, a := range m.Alerts {
			alerts = append(alerts, Single(m, a))
		}
	} else {
		alerts = []bot.Alert{Group(m)}
	}
	var events []hail.Event
	for _, t := range rc.Targets {
		for _, a := range alerts {
			a.Source = rc.Source
			e, err := bot.Event(t.Tenant, t.Format, a)
			if err != nil {
				return nil, err
			}
			e.Key = m.GroupKey
			events = append(events, e)
		}
	}
	return events, nil
}
