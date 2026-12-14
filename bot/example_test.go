package bot_test

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/luminyra/hail"
	"github.com/luminyra/hail/bot"
)

// A WeCom group bot takes markdown, with the status colored.
func ExampleRender() {
	payload, _ := bot.Render(bot.WeCom, bot.Alert{
		Source:   "billing",
		Title:    "Payment provider failing",
		Text:     "12% of charges failed in the last 5 minutes",
		Severity: bot.Critical,
		Fields:   []bot.Field{{Name: "region", Value: "eu-west-1"}},
		Time:     time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC),
	})
	fmt.Println(string(payload))
	// Output:
	// {"markdown":{"content":"**[billing] Payment provider failing**\n\n<font color=\"warning\">Critical</font>\n\n12% of charges failed in the last 5 minutes\n\n> **region**: eu-west-1\n\n2026-12-15 10:00:00 UTC"},"msgtype":"markdown"}
}

// Alerts go through a hail queue: Event renders one for an endpoint's
// format, Endpoint turns the bot's URL and secret into the hail.Endpoint
// the resolver returns, and Sender signs and checks each attempt.
func Example() {
	type channel struct{ URL, Format, Secret string } // as stored, secrets sealed
	channels := map[string]channel{
		"ops": {URL: "https://open.feishu.cn/open-apis/bot/v2/hook/…", Format: "feishu", Secret: "signing secret"},
	}
	var db *sql.DB // your database
	queue, err := hail.NewQueue(db, hail.QueueConfig{Table: "alerts"})
	if err != nil {
		return
	}
	resolver := hail.ResolverFunc(func(ctx context.Context, tenant string) (hail.Endpoint, error) {
		c, ok := channels[tenant]
		if !ok {
			return hail.Endpoint{}, hail.ErrNoEndpoint
		}
		f, err := bot.ParseFormat(c.Format)
		if err != nil {
			return hail.Endpoint{}, err
		}
		return bot.Endpoint(c.URL, f, c.Secret)
	})
	sender := &bot.Sender{UserAgent: "billing"}
	dispatcher, err := hail.NewDispatcher(queue, resolver, hail.DispatcherConfig{Send: sender.Send, InFlight: 1})
	if err != nil {
		return
	}
	_ = dispatcher // run it as a srv component

	ctx := context.Background()
	for tenant, c := range channels {
		e, err := bot.Event(tenant, bot.Format(c.Format), bot.Alert{Type: "payment.failing", Title: "Payment provider failing", Severity: bot.Critical})
		if err != nil {
			return
		}
		_ = queue.Enqueue(ctx, nil, e) // in your transaction
	}
}
