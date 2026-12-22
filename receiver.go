package hail

import (
	"cmp"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"slices"

	"github.com/luminyra/resil"
)

// Receiver is the http.Handler of a webhook URL: it reads the body, verifies
// it and gives it to Handle.
//
// It answers 204 once Handle returns nil, and 500 when Handle fails, so that
// the sender tries again. An error marked with resil.Stop, for a webhook that
// no retry would help, is logged and answered 204 too: Standard Webhooks
// senders retry any answer but a 2xx, hail's Dispatcher among them, which
// also holds back the later events of the key meanwhile.
//
// It answers 401 to a webhook that does not verify, 413 to a body over
// Verifier.MaxBody, closing the connection as http.MaxBytesReader does, 400
// to a body that cannot be read, and 405 to anything but POST. The zero value
// has no secret and refuses every webhook.
type Receiver struct {
	// Verifier holds the secrets, the clock's tolerance and the limit of
	// the body.
	Verifier Verifier
	// SecretsFor, when set, returns secrets that may sign this body besides
	// Verifier.Secrets, such as those of the app it names, where one URL
	// takes the webhooks of several. The body is not verified yet: use it
	// to pick secrets and for nothing else. Return none for a body that
	// names nothing known.
	SecretsFor func(body []byte) []Secret
	// Handle acts on a verified webhook. The id is the same each time a
	// webhook is sent again: drop one already handled. Required.
	Handle func(ctx context.Context, id string, body []byte) error
	// Logger logs the failures of Handle and, at the debug level, why a
	// webhook did not verify, never its body. Nil means slog.Default().
	Logger *slog.Logger
}

// ServeHTTP verifies and handles a webhook.
func (rc *Receiver) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	v := rc.Verifier
	if v.MaxBody <= 0 {
		v.MaxBody = DefaultMaxBody
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, v.MaxBody))
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			http.Error(w, "body too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "cannot read the body", http.StatusBadRequest)
		return
	}
	if rc.SecretsFor != nil {
		v.Secrets = slices.Concat(v.Secrets, rc.SecretsFor(body))
	}
	ctx, id := r.Context(), r.Header.Get(HeaderID)
	logger := cmp.Or(rc.Logger, slog.Default()).With(slog.String("id", id))
	if err := v.Verify(r.Header, body); err != nil {
		logger.DebugContext(ctx, "webhook refused", slog.Any("error", err))
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if err := rc.Handle(ctx, id, body); err != nil {
		if !resil.IsStop(err) {
			logger.ErrorContext(ctx, "webhook failed", slog.Any("error", err))
			http.Error(w, "failed", http.StatusInternalServerError)
			return
		}
		logger.ErrorContext(ctx, "webhook dropped", slog.Any("error", err))
	}
	w.WriteHeader(http.StatusNoContent)
}
