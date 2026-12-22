package hail_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"time"

	"github.com/luminyra/hail"
	"github.com/luminyra/resil"
	"github.com/luminyra/trans/client"
)

// A sender signs a webhook, and the receiver verifies it with the same
// secret.
func Example() {
	secret := hail.NewSecret()
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := hail.Verifier{Secrets: []hail.Secret{secret}}.VerifyRequest(r)
		if err != nil {
			http.Error(w, "bad signature", http.StatusUnauthorized)
			return
		}
		fmt.Printf("%s %s\n", r.Header.Get(hail.HeaderID), body)
	}))
	defer receiver.Close()

	// The test server listens on the loopback address, which the default
	// client refuses.
	sender := &hail.Sender{Client: &http.Client{}}
	err := sender.Send(context.Background(), hail.Delivery{
		Event:    hail.Event{ID: "msg_1", Payload: []byte(`{"type":"user.created"}`)},
		Endpoint: hail.Endpoint{URL: receiver.URL, Secrets: []hail.Secret{secret}},
	})
	fmt.Println(err)
	// Output:
	// msg_1 {"type":"user.created"}
	// <nil>
}

// Sign returns the webhook-signature header of Standard Webhooks. This is
// the test vector of its reference libraries.
func ExampleSign() {
	secret := hail.MustParseSecret("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw")
	at := time.Unix(1614265330, 0)
	fmt.Println(hail.Sign("msg_p5jXN8AQM9LWM0D4loKWxJek", at, []byte(`{"test": 2432232314}`), secret))
	// Output: v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=
}

// While a secret rotates, the sender signs with both and the receiver
// accepts either.
func ExampleVerify() {
	old, current := hail.NewSecret(), hail.NewSecret()
	h := http.Header{}
	hail.SetHeaders(h, "msg_1", time.Now(), []byte("{}"), current, old)
	fmt.Println(hail.Verify(h, []byte("{}"), old))
	fmt.Println(hail.Verify(h, []byte(`{"forged":true}`), old))
	// Output:
	// <nil>
	// hail: no matching webhook signature
}

func ExampleVerifier_VerifyRequest() {
	secret := hail.NewSecret()
	verifier := hail.Verifier{Secrets: []hail.Secret{secret}, MaxBody: 64 << 10}
	handler := func(w http.ResponseWriter, r *http.Request) {
		body, err := verifier.VerifyRequest(r)
		switch {
		case errors.Is(err, hail.ErrBodyTooLarge):
			http.Error(w, "too large", http.StatusRequestEntityTooLarge)
			return
		case err != nil:
			http.Error(w, "bad signature", http.StatusUnauthorized)
			return
		}
		// Drop a webhook-id already handled: one may arrive twice.
		fmt.Printf("handled %s\n", body)
	}
	r := httptest.NewRequest(http.MethodPost, "/hooks", strings.NewReader("{}"))
	hail.SetHeaders(r.Header, "msg_1", time.Now(), []byte("{}"), secret)
	w := httptest.NewRecorder()
	handler(w, r)
	r = httptest.NewRequest(http.MethodPost, "/hooks", strings.NewReader("{}"))
	w = httptest.NewRecorder()
	handler(w, r)
	answer, _ := io.ReadAll(w.Result().Body)
	fmt.Printf("%d %s", w.Code, answer)
	// Output:
	// handled {}
	// 401 bad signature
}

// A Receiver is the handler of a webhook URL.
func ExampleReceiver() {
	secret := hail.NewSecret()
	http.Handle("/hooks", &hail.Receiver{
		Verifier: hail.Verifier{Secrets: []hail.Secret{secret}},
		Handle: func(ctx context.Context, id string, body []byte) error {
			var event struct {
				Type string `json:"type"`
			}
			if err := json.Unmarshal(body, &event); err != nil {
				return resil.Stop(err) // logged and dropped: a retry would fail too
			}
			// Drop an id already handled. Any other error is answered 500,
			// and the sender tries again.
			fmt.Println(id, event.Type)
			return nil
		},
	})

	body := `{"type":"user.created"}`
	r := httptest.NewRequest(http.MethodPost, "/hooks", strings.NewReader(body))
	hail.SetHeaders(r.Header, "msg_1", time.Now(), []byte(body), secret)
	w := httptest.NewRecorder()
	http.DefaultServeMux.ServeHTTP(w, r)
	fmt.Println(w.Code)
	// Output:
	// msg_1 user.created
	// 204
}

// A service enqueues events in the transaction of the change they tell of,
// and runs a dispatcher that delivers them.
func ExampleDispatcher() {
	ctx := context.Background()
	var db *sql.DB // opened with a PostgreSQL driver, such as pgx's stdlib
	queue, err := hail.NewQueue(db, hail.QueueConfig{Table: "webhooks"})
	if err != nil {
		log.Fatal(err)
	}
	if err := queue.CreateTables(ctx); err != nil {
		log.Fatal(err)
	}

	// Each tenant's endpoint, here from a map; usually from a table.
	endpoints := map[string]hail.Endpoint{
		"bot-42": {URL: "https://bots.example.com/hooks", Secrets: []hail.Secret{hail.NewSecret()}, Types: []string{"message.*"}},
	}
	resolver := hail.ResolverFunc(func(_ context.Context, tenant string) (hail.Endpoint, error) {
		if ep, ok := endpoints[tenant]; ok {
			return ep, nil
		}
		return hail.Endpoint{}, hail.ErrNoEndpoint
	})
	dispatcher, err := hail.NewDispatcher(queue, resolver, hail.DispatcherConfig{
		DeadLetter: func(ctx context.Context, e hail.Event, err error) error {
			log.Printf("gave up %s: %v", e.ID, err)
			return nil
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := dispatcher.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer dispatcher.Close()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer tx.Rollback()
	// ... write the message ...
	err = queue.Enqueue(ctx, tx, hail.Event{
		Tenant: "bot-42", Key: "conversation-7", Type: "message.created",
		Payload: []byte(`{"type":"message.created","data":{"id":"m1"}}`),
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		log.Fatal(err)
	}
}

// A Sender without a Client refuses internal addresses. A client.Guard
// provides the client; this one allows 127.0.0.0/8, so that the receiver of
// the example can listen on the loopback address.
func ExampleGuard() {
	ctx := context.Background()
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Println("received", r.Header.Get(hail.HeaderID))
	}))
	defer receiver.Close()
	delivery := hail.Delivery{
		Event:    hail.Event{ID: "msg_1", Payload: []byte(`{"type":"user.created"}`)},
		Endpoint: hail.Endpoint{URL: receiver.URL, Secrets: []hail.Secret{hail.NewSecret()}},
	}

	guard, err := client.NewGuard(client.GuardConfig{
		Allow: []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")},
	})
	if err != nil {
		log.Fatal(err)
	}
	sender := &hail.Sender{Client: guard.Client(nil)}
	fmt.Println(sender.Send(ctx, delivery))

	// The same endpoint, with no allowance, is refused before any connection.
	strict, err := client.NewGuard(client.GuardConfig{})
	if err != nil {
		log.Fatal(err)
	}
	err = (&hail.Sender{Client: strict.Client(nil)}).Send(ctx, delivery)
	fmt.Println(errors.Is(err, client.ErrBlocked))
	// Output:
	// received msg_1
	// <nil>
	// true
}

// QueueConfig.Inject stores the trace context of the request that enqueues
// an event with it, and DispatcherConfig.Extract continues it when the event
// is delivered. The functions fit an OpenTelemetry propagator, as here with
// one hypothetical: prop.Inject(ctx, propagation.MapCarrier(h)) and
// prop.Extract(ctx, propagation.MapCarrier(h)).
func ExampleQueueConfig_inject() {
	type traceKey struct{}
	var db *sql.DB // opened with a PostgreSQL driver, such as pgx's stdlib
	queue, err := hail.NewQueue(db, hail.QueueConfig{
		Inject: func(ctx context.Context, h map[string]string) {
			if id, ok := ctx.Value(traceKey{}).(string); ok {
				h["traceparent"] = id
			}
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	resolver := hail.ResolverFunc(func(context.Context, string) (hail.Endpoint, error) {
		return hail.Endpoint{}, hail.ErrNoEndpoint
	})
	_, err = hail.NewDispatcher(queue, resolver, hail.DispatcherConfig{
		Extract: func(ctx context.Context, h map[string]string) context.Context {
			return context.WithValue(ctx, traceKey{}, h["traceparent"])
		},
	})
	if err != nil {
		log.Fatal(err)
	}
}
