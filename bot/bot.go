// Package bot sends alerts to the incoming webhooks of chat bots through
// hail: Feishu (and Lark, its international edition), WeCom, DingTalk and
// Slack, or as a plain Standard Webhooks payload.
//
// An [Alert] is rendered for a [Format] by [Render], or straight into a
// hail event by [Event]: a Feishu interactive card with a header colored
// by severity, WeCom or DingTalk markdown, Slack Block Kit with a plain
// text fallback, or Standard Webhooks JSON for machines. [Endpoint] turns a
// bot's URL and signing secret into the hail.Endpoint a Resolver returns,
// and [Sender] signs each attempt as the bot asks, at the time it is sent,
// and fails an attempt the bot refused in the body of its 200 answer
// ([Accept]), so that hail retries it.
//
// Bot URLs carry credentials: [Redact] shows only the host, and no error
// of this package includes a URL or a secret.
package bot

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

// Format is the payload a webhook takes.
type Format string

// The formats.
const (
	// Standard is Standard Webhooks JSON, {"type", "timestamp", "data"},
	// signed with a whsec_ secret: for machines rather than people.
	Standard Format = "standard"
	// Feishu is an interactive card for a Feishu custom bot, or one of
	// Lark, Feishu's international edition (open.larksuite.com), which
	// takes the same messages.
	Feishu Format = "feishu"
	// WeCom is a markdown message for a WeCom (WeChat Work) group bot.
	WeCom Format = "wecom"
	// DingTalk is a markdown message for a DingTalk custom robot.
	DingTalk Format = "dingtalk"
	// Slack is a Block Kit message for a Slack incoming webhook.
	Slack Format = "slack"
)

// Formats lists the formats, Standard first.
var Formats = []Format{Standard, Feishu, WeCom, DingTalk, Slack}

// ErrFormat reports a format this package does not know.
var ErrFormat = errors.New("bot: unknown format")

// ParseFormat reads a format by its name, case ignored; empty means
// Standard.
func ParseFormat(s string) (Format, error) {
	if s == "" {
		return Standard, nil
	}
	f := Format(strings.ToLower(s))
	if !f.valid() {
		return "", fmt.Errorf("%w %q: want standard, feishu, wecom, dingtalk or slack", ErrFormat, s)
	}
	return f, nil
}

func (f Format) valid() bool {
	switch f {
	case Standard, Feishu, WeCom, DingTalk, Slack:
		return true
	}
	return false
}

// Signed reports whether the format's bot may have a signing secret of
// its own: Feishu and DingTalk. Standard is signed with a whsec_ secret;
// WeCom and Slack take none, since their URL is the credential.
func (f Format) Signed() bool { return f == Feishu || f == DingTalk }

// answersInBody reports whether the bot answers 200 with an error code in
// the body when it refuses a message.
func (f Format) answersInBody() bool { return f == Feishu || f == WeCom || f == DingTalk }

// Severity is how urgent an alert is.
type Severity string

// The severities, from least to most urgent.
const (
	Info     Severity = "info"
	Warning  Severity = "warning"
	Critical Severity = "critical"
)

// ParseSeverity reads a severity as monitoring systems spell it, case
// ignored: critical, page, high, error, fatal, emergency, alert and
// disaster are Critical; info, informational, low, none, notice and debug
// are Info; anything else, empty included, is Warning, since an alert
// that says nothing is still worth a look.
func ParseSeverity(s string) Severity {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "critical", "crit", "page", "high", "error", "err", "fatal", "emergency", "emerg", "alert", "disaster":
		return Critical
	case "info", "informational", "low", "none", "notice", "debug", "ok":
		return Info
	}
	return Warning
}

// rank orders the severities, unknown ones as Warning.
func (s Severity) rank() int {
	switch s {
	case Info:
		return 0
	case Critical:
		return 2
	}
	return 1
}

// Max returns the more urgent of s and t.
func (s Severity) Max(t Severity) Severity {
	if t.rank() > s.rank() {
		return t
	}
	return s
}

// label names the severity for people, as the alert's status.
func (s Severity) label() string {
	switch s.rank() {
	case 0:
		return "Info"
	case 2:
		return "Critical"
	}
	return "Warning"
}

// Field is a name and value shown with an alert, such as a host or a
// region.
type Field struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// Alert is what happened, for people to read in a chat and for machines
// in a Standard Webhooks payload.
type Alert struct {
	// Type is the event type, such as provider.disabled: the type of the
	// hail event, for Endpoint.Types, and of the Standard payload.
	Type string
	// Source, when set, prefixes the title in brackets, such as [weir],
	// so that a chat with several senders tells them apart. DingTalk
	// robots with a keyword check need the keyword in the message; a
	// source is a good place for it.
	Source string
	// Title is a short headline.
	Title string
	// Text is the detail, in plain text; line breaks are kept.
	Text string
	// Severity colors and labels the message. Empty means Warning.
	Severity Severity
	// Resolved marks an alert that is over: it is shown in green and
	// labeled resolved, whatever its severity.
	Resolved bool
	// Fields are shown as a list of names and values, in order.
	Fields []Field
	// Link, when set, is a URL to see more, shown as a button or link
	// labeled LinkText ("Open" when empty).
	Link     string
	LinkText string
	// Time is when it happened: the Standard payload's timestamp, and a
	// footnote in chats. Zero means the time of rendering for Standard,
	// and no footnote.
	Time time.Time
	// Data is the Standard payload's data. Nil sends an empty object.
	// The chat formats do not send it.
	Data any
}

// heading is the title as shown: source, status and title.
func (a Alert) heading() string {
	h := a.Title
	if h == "" {
		h = firstLine(a.Text)
	}
	if a.Resolved {
		h = "Resolved: " + h
	}
	if a.Source != "" {
		h = "[" + a.Source + "] " + h
	}
	return h
}

// status labels the alert's state: its severity, or Resolved.
func (a Alert) status() string {
	if a.Resolved {
		return "Resolved"
	}
	return a.Severity.label()
}

// body is the text, unless it was the heading's only line.
func (a Alert) body() string {
	if a.Title == "" && !strings.Contains(a.Text, "\n") {
		return ""
	}
	return a.Text
}

// footnote dates the alert, if it has a time.
func (a Alert) footnote() string {
	if a.Time.IsZero() {
		return ""
	}
	return a.Time.UTC().Format("2006-01-02 15:04:05 UTC")
}

// fallback is the alert in one line of plain text, as chat notifications
// preview it.
func (a Alert) fallback() string {
	line := a.heading()
	if b := a.body(); b != "" {
		line += ": " + strings.Join(strings.Fields(b), " ")
	}
	return line
}

func firstLine(s string) string {
	line, _, _ := strings.Cut(s, "\n")
	return line
}

// Limits keep messages within what the bots take, with room for the rest
// of the payload.
const (
	maxText      = 4000 // bytes of a markdown message or card text
	maxHeader    = 150  // characters of a Slack header block
	maxSection   = 3000 // characters of a Slack section text
	maxField     = 2000 // characters of a Slack field
	maxFields    = 10   // fields of a Slack section
	maxCardTitle = 200  // characters of a Feishu card title
)

// truncateBytes cuts s to at most n bytes, at a character boundary,
// marking the cut with an ellipsis.
func truncateBytes(s string, n int) string {
	if len(s) <= n {
		return s
	}
	cut := n - len("…")
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + "…"
}

// truncateRunes cuts s to at most n characters, marking the cut with an
// ellipsis.
func truncateRunes(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	r := []rune(s)
	return string(r[:n-1]) + "…"
}

// Render builds an alert's payload in a format. Invalid UTF-8 in the alert,
// such as an upstream's error text cut inside a character, is replaced with
// U+FFFD.
func Render(f Format, a Alert) ([]byte, error) {
	if a.Link != "" {
		u, err := url.Parse(a.Link)
		if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || strings.ContainsAny(a.Link, " \\<>") {
			slog.Warn("hail/bot: omitted invalid alert link", "format", f)
			a.Link = ""
		}
	}
	var v any
	switch f {
	case Standard:
		v = standard(a)
	case Feishu:
		v = feishu(a)
	case WeCom:
		v = wecom(a)
	case DingTalk:
		v = dingtalk(a)
	case Slack:
		v = slack(a)
	default:
		return nil, fmt.Errorf("%w %q", ErrFormat, f)
	}
	return json.Marshal(v, json.Deterministic(true), jsontext.AllowInvalidUTF8(true))
}

func standard(a Alert) any {
	at := a.Time
	if at.IsZero() {
		at = time.Now()
	}
	data := a.Data
	if data == nil {
		data = map[string]any{}
	}
	return map[string]any{"type": a.Type, "timestamp": at.UTC().Format(time.RFC3339), "data": data}
}

func linkText(a Alert) string {
	if a.LinkText != "" {
		return a.LinkText
	}
	return "Open"
}

// The colors of a Feishu card's header.
func feishuTemplate(a Alert) string {
	if a.Resolved {
		return "green"
	}
	switch a.Severity.rank() {
	case 0:
		return "blue"
	case 2:
		return "red"
	}
	return "orange"
}

type object = map[string]any

func plain(s string) object { return object{"tag": "plain_text", "content": s} }

// Full-width punctuation keeps each replacement a single truncation unit.
func neutralize(extra string) func(string) string {
	syntax := "[]()<>*" + "`" + extra
	return func(s string) string {
		return strings.Map(func(r rune) rune {
			if strings.ContainsRune(syntax, r) {
				return r + 0xfee0
			}
			return r
		}, s)
	}
}

var (
	wecomText  = neutralize("#")
	dingText   = neutralize("#_")
	feishuText = neutralize("_~")
)
var linkEscapes = strings.NewReplacer("(", "%28", ")", "%29", "[", "%5B", "]", "%5D")

func markdownHeading(a Alert, md func(string) string) string {
	a.Title, a.Source, a.Text = md(a.Title), md(a.Source), md(a.Text)
	return a.heading()
}

// feishu renders an interactive card (message card JSON 1.0), which
// custom bots of Feishu and Lark take.
func feishu(a Alert) any {
	var elements []any
	if b := a.body(); b != "" {
		elements = append(elements, object{"tag": "markdown", "content": truncateBytes(feishuText(b), maxText)})
	}
	if len(a.Fields) > 0 {
		var fields []any
		for _, f := range a.Fields {
			fields = append(fields, object{"is_short": true, "text": object{"tag": "lark_md", "content": "**" + feishuText(f.Name) + "**\n" + feishuText(f.Value)}})
		}
		elements = append(elements, object{"tag": "div", "fields": fields})
	}
	if a.Link != "" {
		elements = append(elements, object{"tag": "action", "actions": []any{
			object{"tag": "button", "text": plain(linkText(a)), "type": "default", "url": a.Link},
		}})
	}
	note := a.status()
	if fn := a.footnote(); fn != "" {
		note += " · " + fn
	}
	elements = append(elements, object{"tag": "note", "elements": []any{plain(note)}})
	return object{"msg_type": "interactive", "card": object{
		"config":   object{"wide_screen_mode": true},
		"header":   object{"title": plain(truncateRunes(a.heading(), maxCardTitle)), "template": feishuTemplate(a)},
		"elements": elements,
	}}
}

// markdown is the message of WeCom and DingTalk: a heading, the status,
// the text, the fields, the link and the time. status renders the status
// line, br the line break within the text.
func markdown(a Alert, heading, status, br string, md func(string) string) string {
	var b strings.Builder
	b.WriteString(heading)
	b.WriteString("\n\n")
	b.WriteString(status)
	if t := a.body(); t != "" {
		b.WriteString("\n\n")
		b.WriteString(strings.ReplaceAll(md(t), "\n", br))
	}
	if len(a.Fields) > 0 {
		b.WriteString("\n\n")
		for i, f := range a.Fields {
			if i > 0 {
				b.WriteString(br)
			}
			b.WriteString("> **" + md(f.Name) + "**: " + md(f.Value))
		}
	}
	if a.Link != "" {
		link := "\n\n[" + md(linkText(a)) + "](" + linkEscapes.Replace(a.Link) + ")"
		if b.Len()+len(link) <= maxText {
			b.WriteString(link)
		}
	}
	if fn := a.footnote(); fn != "" && b.Len()+len(fn)+2 <= maxText {
		b.WriteString("\n\n" + fn)
	}
	return truncateBytes(b.String(), maxText)
}

// wecom renders a markdown message. WeCom colors text info (green),
// comment (grey) or warning (orange red).
func wecom(a Alert) any {
	color := "warning"
	switch {
	case a.Resolved:
		color = "info"
	case a.Severity.rank() == 0:
		color = "comment"
	}
	status := `<font color="` + color + `">` + a.status() + `</font>`
	return object{"msgtype": "markdown", "markdown": object{"content": markdown(a, "**"+markdownHeading(a, wecomText)+"**", status, "\n", wecomText)}}
}

// dingtalk renders a markdown message, whose title is what notifications
// show.
func dingtalk(a Alert) any {
	text := markdown(a, "#### "+markdownHeading(a, dingText), "**"+a.status()+"**", "  \n", dingText)
	return object{"msgtype": "markdown", "markdown": object{"title": truncateRunes(a.heading(), maxCardTitle), "text": text}}
}

// slackEscape escapes the characters Slack's mrkdwn gives a meaning to.
var slackEscape = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;")

// slackLimit never splits an entity inserted by slackEscape.
func slackLimit(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	cut := strings.TrimSuffix(truncateRunes(s, n), "…")
	if i := strings.LastIndexByte(cut, '&'); i >= 0 && !strings.Contains(cut[i:], ";") {
		cut = cut[:i]
	}
	return cut + "…"
}

func slackText(kind, s string) object { return object{"type": kind, "text": s} }

// slack renders Block Kit blocks, with the alert in one line as the text
// that notifications show.
func slack(a Alert) any {
	blocks := []any{object{"type": "header", "text": slackText("plain_text", truncateRunes(a.heading(), maxHeader))}}
	if b := a.body(); b != "" {
		blocks = append(blocks, object{"type": "section", "text": slackText("mrkdwn", slackLimit(slackEscape.Replace(b), maxSection))})
	}
	for chunk := range slices.Chunk(a.Fields, maxFields) {
		var fields []any
		for _, f := range chunk {
			fields = append(fields, slackText("mrkdwn", slackLimit("*"+slackEscape.Replace(f.Name)+"*\n"+slackEscape.Replace(f.Value), maxField)))
		}
		blocks = append(blocks, object{"type": "section", "fields": fields})
	}
	if a.Link != "" {
		blocks = append(blocks, object{"type": "actions", "elements": []any{
			object{"type": "button", "text": slackText("plain_text", linkText(a)), "url": a.Link},
		}})
	}
	context := "*" + a.status() + "*"
	if fn := a.footnote(); fn != "" {
		context += " · " + fn
	}
	blocks = append(blocks, object{"type": "context", "elements": []any{slackText("mrkdwn", context)}})
	return object{"text": slackLimit(slackEscape.Replace(a.fallback()), maxSection), "blocks": blocks}
}
