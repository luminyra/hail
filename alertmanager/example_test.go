package alertmanager_test

import (
	"database/sql"
	"net/http"

	"github.com/luminyra/hail"
	"github.com/luminyra/hail/alertmanager"
	"github.com/luminyra/hail/bot"
)

// The receiver queues each notification for a Feishu and a WeCom bot,
// whose endpoints the dispatcher's resolver finds by tenant, as in the bot
// package's example.
func Example() {
	var db *sql.DB // your database
	queue, err := hail.NewQueue(db, hail.QueueConfig{Table: "alerts"})
	if err != nil {
		return
	}
	http.Handle("POST /alertmanager", &alertmanager.Receiver{
		Queue:  queue,
		Source: "prod",
		Token:  "a long random token", // http_config.authorization.credentials
		Targets: []alertmanager.Target{
			{Tenant: "oncall-feishu", Format: bot.Feishu},
			{Tenant: "oncall-wecom", Format: bot.WeCom},
		},
	})
}
