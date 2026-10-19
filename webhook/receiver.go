package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	rstore "github.com/Easlkad/relay/store"
	"github.com/Easlkad/relay/verify"
	"github.com/Easlkad/settle/store"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Receipt outcomes.
const (
	Processed = "processed"
	Duplicate = "duplicate"
	Failed    = "failed"
	Rejected  = "rejected"
)

// Receipt is one request the receiver got.
type Receipt struct {
	ID          int64     `json:"id"`
	WebhookID   string    `json:"webhook_id"`
	EventType   string    `json:"event_type"`
	EventID     *string   `json:"event_id"`
	Verified    bool      `json:"signature_verified"`
	VerifyError *string   `json:"verify_error"`
	Outcome     string    `json:"outcome"`
	Answer      *int      `json:"answer"`
	ReceivedAt  time.Time `json:"received_at"`
}

// Receiver is every session's webhook receiver, at /hooks/{session}. It
// checks the signature with the session's secret and acts on each event
// once, by its webhook-id, as a merchant's receiver should. How it answers
// is the session's to choose: ok answers 200; fail answers 500 without
// acting, and relay retries; hang acts and then never answers, so relay
// times out and retries an event already acted on, which the receiver
// recognises.
type Receiver struct {
	pool   *pgxpool.Pool
	relay  *rstore.Store
	logger *slog.Logger
	// Hang is the longest a hanging answer is held back before the
	// connection is dropped.
	Hang time.Duration
	// Keep is how many requests a session keeps besides the processed
	// ones, which are kept for deduplication.
	Keep int
}

// Receiver returns the receiver of the hub's endpoints.
func (h *Hub) Receiver(logger *slog.Logger) *Receiver {
	return &Receiver{pool: h.pool, relay: h.relay, logger: logger, Hang: 10 * time.Second, Keep: 200}
}

const maxBody = 64 << 10

func (rc *Receiver) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /hooks/{session}", rc.receive)
	return mux
}

func (rc *Receiver) receive(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		http.Error(w, "body too large", http.StatusRequestEntityTooLarge)
		return
	}
	sessionID := r.PathValue("session")
	var endpointID *int64
	var mode string
	err = rc.pool.QueryRow(ctx, `SELECT webhook_endpoint_id, webhook_mode FROM settle_sessions WHERE id = $1`, sessionID).Scan(&endpointID, &mode)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && endpointID == nil {
		// A 4xx other than 408 and 429 makes relay give up at once.
		http.Error(w, "no such session", http.StatusGone)
		return
	}
	if err != nil {
		rc.fail(w, err)
		return
	}
	ep, err := rc.relay.Endpoint(ctx, *endpointID)
	if errors.Is(err, rstore.ErrNotFound) {
		http.Error(w, "no such session", http.StatusGone)
		return
	}
	if err != nil {
		rc.fail(w, err)
		return
	}

	rec := Receipt{WebhookID: r.Header.Get("webhook-id")}
	var envelope struct {
		Type string `json:"type"`
		Data struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if json.Unmarshal(body, &envelope) == nil {
		rec.EventType = envelope.Type
		if envelope.Data.ID != "" {
			rec.EventID = &envelope.Data.ID
		}
	}
	verifyErr := rc.verify(ep, r.Header, body)
	answer := http.StatusOK
	switch {
	case verifyErr != nil:
		msg := verifyErr.Error()
		rec.VerifyError, rec.Outcome, answer = &msg, Rejected, http.StatusUnauthorized
	case mode == store.WebhookFail:
		rec.Outcome, answer = Failed, http.StatusInternalServerError
	default:
		rec.Outcome = Processed
	}
	if mode == store.WebhookHang && verifyErr == nil {
		answer = 0
	}
	if rec.Outcome, err = rc.record(ctx, sessionID, rec, answer); err != nil {
		rc.fail(w, err)
		return
	}
	if answer == 0 {
		// Acted on, but the answer never leaves.
		select {
		case <-time.After(rc.Hang):
		case <-ctx.Done():
		}
		panic(http.ErrAbortHandler)
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(answer)
	io.WriteString(w, rec.Outcome+"\n")
}

func (rc *Receiver) verify(ep *rstore.Endpoint, h http.Header, body []byte) error {
	var err error
	for _, secret := range ep.SigningSecrets(time.Now()) {
		v, verr := verify.New(secret)
		if verr != nil {
			return verr
		}
		if _, err = v.Verify(h, body); err == nil {
			return nil
		}
	}
	return err
}

// record stores a receipt. A verified one is processed if no earlier
// receipt of its webhook-id was; that is decided by a unique index, so of
// two concurrent arrivals one is processed and the other a duplicate. An
// answer of 0 is stored as none.
func (rc *Receiver) record(ctx context.Context, sessionID string, rec Receipt, answer int) (string, error) {
	var stored *int
	if answer != 0 {
		stored = &answer
	}
	err := pgx.BeginFunc(ctx, rc.pool, func(tx pgx.Tx) error {
		insert := `INSERT INTO settle_webhook_inbox (session_id, webhook_id, event_type, event_id, verify_error, outcome, answer)
			VALUES ($1, $2, $3, $4, $5, $6, $7)`
		if rec.Outcome == Processed {
			tag, err := tx.Exec(ctx, insert+` ON CONFLICT (session_id, webhook_id) WHERE outcome = 'processed' DO NOTHING`,
				sessionID, rec.WebhookID, rec.EventType, rec.EventID, rec.VerifyError, rec.Outcome, stored)
			if err != nil || tag.RowsAffected() == 1 {
				return err
			}
			rec.Outcome = Duplicate
		}
		if _, err := tx.Exec(ctx, insert, sessionID, rec.WebhookID, rec.EventType, rec.EventID, rec.VerifyError, rec.Outcome, stored); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `DELETE FROM settle_webhook_inbox WHERE session_id = $1 AND outcome <> 'processed'
			AND id <= (SELECT id FROM settle_webhook_inbox WHERE session_id = $1 AND outcome <> 'processed' ORDER BY id DESC OFFSET $2 LIMIT 1)`,
			sessionID, rc.Keep)
		return err
	})
	return rec.Outcome, err
}

func (rc *Receiver) fail(w http.ResponseWriter, err error) {
	rc.logger.Error("webhook receiver", "err", err)
	http.Error(w, "receiver error", http.StatusInternalServerError)
}

// Inbox lists the latest requests a session's receiver got, newest first.
func Inbox(ctx context.Context, db store.DB, sessionID string, limit int) ([]Receipt, error) {
	rows, err := db.Query(ctx, `SELECT id, webhook_id, event_type, event_id, verify_error, outcome, answer, received_at
		FROM settle_webhook_inbox WHERE session_id = $1 ORDER BY id DESC LIMIT $2`, sessionID, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Receipt, error) {
		var r Receipt
		err := row.Scan(&r.ID, &r.WebhookID, &r.EventType, &r.EventID, &r.VerifyError, &r.Outcome, &r.Answer, &r.ReceivedAt)
		r.Verified = r.VerifyError == nil
		return r, err
	})
}
