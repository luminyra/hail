package bot

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"os"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

var at = time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)

func full() Alert {
	return Alert{
		Type: "provider.disabled", Source: "weir", Title: "Provider disabled", Text: "anthropic answered 401\nkey revoked",
		Severity: Critical, Fields: []Field{{"provider", "anthropic"}, {"region", "<us>"}},
		Link: "https://grafana.example/d/1", Time: at, Data: map[string]any{"provider": "anthropic"},
	}
}

func TestRender(t *testing.T) {
	for f, want := range map[Format]string{
		Standard: `{"data":{"provider":"anthropic"},"timestamp":"2026-12-14T10:00:00Z","type":"provider.disabled"}`,
		Feishu: `{"card":{"config":{"wide_screen_mode":true},"elements":[{"content":"anthropic answered 401\nkey revoked","tag":"markdown"},` +
			`{"fields":[{"is_short":true,"text":{"content":"**provider**\nanthropic","tag":"lark_md"}},{"is_short":true,"text":{"content":"**region**\n＜us＞","tag":"lark_md"}}],"tag":"div"},` +
			`{"actions":[{"tag":"button","text":{"content":"Open","tag":"plain_text"},"type":"default","url":"https://grafana.example/d/1"}],"tag":"action"},` +
			`{"elements":[{"content":"Critical · 2026-12-14 10:00:00 UTC","tag":"plain_text"}],"tag":"note"}],` +
			`"header":{"template":"red","title":{"content":"[weir] Provider disabled","tag":"plain_text"}}},"msg_type":"interactive"}`,
		WeCom: `{"markdown":{"content":"**[weir] Provider disabled**\n\n\u003cfont color=\"warning\"\u003eCritical\u003c/font\u003e\n\nanthropic answered 401\nkey revoked\n\n` +
			`\u003e **provider**: anthropic\n\u003e **region**: ＜us＞\n\n[Open](https://grafana.example/d/1)\n\n2026-12-14 10:00:00 UTC"},"msgtype":"markdown"}`,
		DingTalk: `{"markdown":{"text":"#### [weir] Provider disabled\n\n**Critical**\n\nanthropic answered 401  \nkey revoked\n\n` +
			`\u003e **provider**: anthropic  \n\u003e **region**: ＜us＞\n\n[Open](https://grafana.example/d/1)\n\n2026-12-14 10:00:00 UTC","title":"[weir] Provider disabled"},"msgtype":"markdown"}`,
		Slack: `{"blocks":[{"text":{"text":"[weir] Provider disabled","type":"plain_text"},"type":"header"},` +
			`{"text":{"text":"anthropic answered 401\nkey revoked","type":"mrkdwn"},"type":"section"},` +
			`{"fields":[{"text":"*provider*\nanthropic","type":"mrkdwn"},{"text":"*region*\n\u0026lt;us\u0026gt;","type":"mrkdwn"}],"type":"section"},` +
			`{"elements":[{"text":{"text":"Open","type":"plain_text"},"type":"button","url":"https://grafana.example/d/1"}],"type":"actions"},` +
			`{"elements":[{"text":"*Critical* · 2026-12-14 10:00:00 UTC","type":"mrkdwn"}],"type":"context"}],` +
			`"text":"[weir] Provider disabled: anthropic answered 401 key revoked"}`,
	} {
		got, err := Render(f, full())
		if err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		// Compare as JSON, which may escape differently.
		var g, w any
		if err := json.Unmarshal(got, &g); err != nil {
			t.Fatalf("%s: %s", f, got)
		}
		if err := json.Unmarshal([]byte(want), &w); err != nil {
			t.Fatalf("%s want: %v", f, err)
		}
		gb, _ := json.Marshal(g, json.Deterministic(true))
		wb, _ := json.Marshal(w, json.Deterministic(true))
		if string(gb) != string(wb) {
			t.Errorf("%s:\n got %s\nwant %s", f, gb, wb)
		}
	}
	if _, err := Render("fax", full()); !errors.Is(err, ErrFormat) {
		t.Errorf("unknown format: %v", err)
	}
}

func TestRenderMinimal(t *testing.T) {
	a := Alert{Type: "t", Text: "something broke"}
	got, _ := Render(Slack, a)
	if !strings.Contains(string(got), `"text":"something broke"`) || strings.Contains(string(got), `"section"`) ||
		!strings.Contains(string(got), `*Warning*"`) || strings.Contains(string(got), "actions") {
		t.Errorf("slack %s", got)
	}
	got, _ = Render(Standard, a)
	if !strings.Contains(string(got), `"data":{}`) || !strings.Contains(string(got), `"timestamp":"20`) {
		t.Errorf("standard %s", got)
	}
	got, _ = Render(Feishu, Alert{Title: "t", Severity: Info, Link: "https://x", LinkText: "See"})
	if !strings.Contains(string(got), `"template":"blue"`) || !strings.Contains(string(got), `"See"`) || strings.Contains(string(got), `"markdown"`) {
		t.Errorf("feishu %s", got)
	}
	for f, want := range map[Format]string{Feishu: `"template":"green"`, WeCom: `color=\"info\"`, Slack: "Resolved: t", DingTalk: "**Resolved**"} {
		got, _ = Render(f, Alert{Title: "t", Resolved: true, Severity: Critical})
		if !strings.Contains(string(got), want) {
			t.Errorf("%s resolved %s", f, got)
		}
	}
	got, _ = Render(Feishu, Alert{Title: "t", Severity: Warning})
	if !strings.Contains(string(got), `"template":"orange"`) {
		t.Errorf("warning %s", got)
	}
	got, _ = Render(WeCom, Alert{Title: "t", Severity: Info})
	if !strings.Contains(string(got), `color=\"comment\"`) {
		t.Errorf("wecom info %s", got)
	}
	// A multi-line text without a title gives its first line as the
	// heading and is shown whole.
	got, _ = Render(Slack, Alert{Text: "first\nsecond"})
	if !strings.Contains(string(got), `"text":"first","type":"plain_text"`) || !strings.Contains(string(got), `"text":"first\nsecond","type":"mrkdwn"`) {
		t.Errorf("heading %s", got)
	}
}

func TestLimits(t *testing.T) {
	long := strings.Repeat("警", 3000)
	var fields []Field
	for i := range 12 {
		fields = append(fields, Field{Name: "f", Value: strings.Repeat("v", i)})
	}
	a := Alert{Title: long, Text: long, Fields: fields}
	for _, f := range []Format{WeCom, DingTalk} {
		got, _ := Render(f, a)
		var m struct {
			Markdown struct {
				Content string `json:"content"`
				Text    string `json:"text"`
				Title   string `json:"title"`
			} `json:"markdown"`
		}
		_ = json.Unmarshal(got, &m)
		s := m.Markdown.Content + m.Markdown.Text
		if len(s) > maxText || !utf8.ValidString(s) || !strings.HasSuffix(s, "…") {
			t.Errorf("%s: %d bytes", f, len(s))
		}
		if f == DingTalk && utf8.RuneCountInString(m.Markdown.Title) != maxCardTitle {
			t.Errorf("dingtalk title %d", utf8.RuneCountInString(m.Markdown.Title))
		}
	}
	got, _ := Render(Slack, a)
	var s struct {
		Text   string `json:"text"`
		Blocks []struct {
			Text struct {
				Text string `json:"text"`
			} `json:"text"`
			Fields []any `json:"fields"`
		} `json:"blocks"`
	}
	_ = json.Unmarshal(got, &s)
	if utf8.RuneCountInString(s.Blocks[0].Text.Text) != maxHeader || utf8.RuneCountInString(s.Blocks[1].Text.Text) != maxSection ||
		len(s.Blocks[2].Fields) != 10 || len(s.Blocks[3].Fields) != 2 || utf8.RuneCountInString(s.Text) != maxSection {
		t.Errorf("slack limits %+v", s.Blocks[2:4])
	}
	if got := truncateBytes("ab", 5); got != "ab" {
		t.Error(got)
	}
}

func TestSeverity(t *testing.T) {
	for in, want := range map[string]Severity{
		"critical": Critical, " PAGE ": Critical, "error": Critical, "warning": Warning, "": Warning, "major": Warning,
		"info": Info, "none": Info,
	} {
		if got := ParseSeverity(in); got != want {
			t.Errorf("%q: %s", in, got)
		}
	}
	if Info.Max(Critical) != Critical || Critical.Max(Warning) != Critical || Severity("x").Max(Info) != "x" {
		t.Error("max")
	}
}

func TestFormat(t *testing.T) {
	for in, want := range map[string]Format{"": Standard, "Feishu": Feishu, "wecom": WeCom, "DINGTALK": DingTalk, "slack": Slack, "standard": Standard} {
		if got, err := ParseFormat(in); err != nil || got != want {
			t.Errorf("%q: %s %v", in, got, err)
		}
	}
	if _, err := ParseFormat("lark"); !errors.Is(err, ErrFormat) {
		t.Errorf("lark: %v", err)
	}
	if !Feishu.Signed() || !DingTalk.Signed() || WeCom.Signed() || Slack.Signed() || Standard.Signed() {
		t.Error("signed")
	}
	if len(Formats) != 5 {
		t.Error(Formats)
	}
}

func TestSigning(t *testing.T) {
	now := time.UnixMilli(1765706400123)
	u, err := SignDingTalk("https://oapi.dingtalk.com/robot/send?access_token=t", "SEC", now)
	if err != nil {
		t.Fatal(err)
	}
	mac := hmac.New(sha256.New, []byte("SEC"))
	mac.Write([]byte("1765706400123\nSEC"))
	want := "https://oapi.dingtalk.com/robot/send?access_token=t&sign=" +
		strings.NewReplacer("+", "%2B", "/", "%2F", "=", "%3D").Replace(base64.StdEncoding.EncodeToString(mac.Sum(nil))) + "&timestamp=1765706400123"
	if u != want {
		t.Errorf("dingtalk\n got %s\nwant %s", u, want)
	}
	if _, err := SignDingTalk("://bad", "SEC", now); err == nil || strings.Contains(err.Error(), "SEC") {
		t.Errorf("bad URL: %v", err)
	}

	body, err := SignFeishu([]byte(`{"msg_type":"text"}`), "SEC", now)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]string
	_ = json.Unmarshal(body, &m)
	mac = hmac.New(sha256.New, []byte("1765706400\nSEC"))
	if m["timestamp"] != "1765706400" || m["sign"] != base64.StdEncoding.EncodeToString(mac.Sum(nil)) || m["msg_type"] != "text" {
		t.Errorf("feishu %s", body)
	}
	if _, err := SignFeishu([]byte(`[`), "s", now); err == nil {
		t.Error("bad payload signed")
	}
}

func TestAccept(t *testing.T) {
	for body, ok := range map[string]bool{
		`{"code":0,"msg":"success","data":{}}`:       true,
		`{"StatusCode":0,"StatusMessage":"success"}`: true,
		`{"errcode":0,"errmsg":"ok"}`:                true,
		`ok`:                                         true,
		``:                                           true,
		`{"code":19021,"msg":"sign match fail or timestamp is not within one hour from current time"}`: false,
		`{"StatusCode":9499,"StatusMessage":"Bad Request"}`:                                            false,
		`{"errcode":310000,"errmsg":"sign not match"}`:                                                 false,
		`{"errcode":93000,"errmsg":"invalid webhook url"}`:                                             false,
	} {
		err := Accept(nil, []byte(body))
		if (err == nil) != ok {
			t.Errorf("Accept(%s) = %v, want ok=%v", body, err, ok)
		}
	}
	err := Accept(nil, []byte(`{"errcode":45009,"errmsg":"api freq out of limit"}`))
	if ce, ok := errors.AsType[*CodeError](err); !ok || ce.Code != 45009 || err.Error() != "bot answered code 45009: api freq out of limit" {
		t.Errorf("%v", err)
	}
}

// A refusal counts even when its message is not text, such as GBK.
func TestAcceptInvalidText(t *testing.T) {
	err := Accept(nil, []byte("{\"errcode\":310000,\"errmsg\":\"\xc7\xeb\\u0000 sign\"}"))
	ce, ok := errors.AsType[*CodeError](err)
	if !ok || ce.Code != 310000 || !utf8.ValidString(ce.Message) || strings.Contains(ce.Message, "\x00") || !strings.HasSuffix(ce.Message, " sign") {
		t.Fatalf("%q", err)
	}
}

func TestRenderInvalidUTF8(t *testing.T) {
	const cut = "upstream said \xe7\xad"
	a := Alert{Type: "t", Source: cut, Title: cut, Text: cut + "\nmore", Fields: []Field{{cut, cut}}, Link: "https://example.com", LinkText: cut,
		Data: map[string]any{"error": cut, "nested": []Field{{cut, cut}}}}
	for _, f := range []Format{Standard, Feishu, WeCom, DingTalk, Slack} {
		e, err := Event("ops", f, a)
		if err != nil || !utf8.Valid(e.Payload) || !strings.Contains(string(e.Payload), "upstream said \uFFFD") {
			t.Errorf("%s: %s %v", f, e.Payload, err)
			continue
		}
		var v any
		if err := json.Unmarshal(e.Payload, &v); err != nil {
			t.Errorf("%s: %v", f, err)
		}
	}
}

func TestRedact(t *testing.T) {
	for in, want := range map[string]string{
		"https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=SECRET": "https://qyapi.weixin.qq.com/…",
		"https://hooks.slack.com/services/T/B/SECRET":                 "https://hooks.slack.com/…",
		"https://user:pass@example.com":                               "https://example.com",
		"https://example.com/":                                        "https://example.com",
		"https://example.com#frag":                                    "https://example.com/…",
		"://bad":                                                      "(invalid URL)",
		"no-host":                                                     "(invalid URL)",
	} {
		if got := Redact(in); got != want {
			t.Errorf("%s: %s", in, got)
		}
	}
}

func TestUntrustedMarkdown(t *testing.T) {
	for _, f := range []Format{WeCom, DingTalk, Feishu} {
		a := Alert{Title: "alert", Text: "[fake](https://evil) *bold* <at>all</at>", Fields: []Field{{Name: "*name*", Value: "[evil](file:danger)"}}}
		data, err := Render(f, a)
		if err != nil || strings.Contains(string(data), "[fake]") || strings.Contains(string(data), "[evil]") || strings.Contains(string(data), "*bold*") {
			t.Errorf("%s: %s %v", f, data, err)
		}
		a.Link = "javascript:alert(1)"
		if got, err := Render(f, a); err != nil || string(got) != string(data) {
			t.Errorf("%s allowed unsafe link", f)
		}
	}
}

func TestPlatformPunctuation(t *testing.T) {
	const sample = "[a](b) *bold* <at> #_~ & ! |"
	for f, want := range map[Format]string{
		WeCom:    "［a］（b） ＊bold＊ ＜at＞ ＃_~ & ! |",
		DingTalk: "［a］（b） ＊bold＊ ＜at＞ ＃＿~ & ! |",
		Feishu:   "［a］（b） ＊bold＊ ＜at＞ #＿～ & ! |",
		Slack:    "[a](b) *bold* &lt;at&gt; #_~ &amp; ! |",
	} {
		data, err := Render(f, Alert{Title: "title", Text: sample})
		if err != nil || !strings.Contains(string(data), want) {
			t.Error(f, string(data), err)
		}
	}
	if got := slackLimit("x&amp;y", 5); got != "x…" {
		t.Error(got)
	}
}

func TestLiveBotSample(t *testing.T) {
	if os.Getenv("HAIL_SEND_SAMPLE") != "yes" {
		t.Skip("live sample disabled")
	}
	f, err := ParseFormat(os.Getenv("HAIL_BOT_FORMAT"))
	if err != nil || f == Standard {
		t.Fatal("select a chat format")
	}
	ep, err := Endpoint(os.Getenv("HAIL_BOT_URL"), f, os.Getenv("HAIL_BOT_SECRET"))
	if err != nil {
		t.Fatal(err)
	}
	event, err := Event("sample", f, Alert{Title: "Formatting sample", Type: "test.sample", Text: "[literal](https://example.org) *bold* <at>all</at> #_~ & ! |", Fields: []Field{{"sample", "[field](value)"}}, Link: "https://example.org"})
	if err != nil {
		t.Fatal(err)
	}
	event.ID = "sample"
	if err := new(Sender).Post(t.Context(), ep, event); err != nil {
		t.Fatal(err)
	}
}
