// Package store keeps sandbox sessions, payments, their timelines, events
// and idempotency records in Postgres. Balances are not here: they live only
// in the ledger.
//
// Functions that change a payment take the caller's transaction, so that
// the API can commit them together with the idempotency record and, later,
// the saga's first job.
package store

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/Easlkad/settle/payment"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrations embed.FS

const (
	SessionOpening = "opening"
	SessionActive  = "active"
	SessionClosing = "closing"
)

var (
	ErrNotFound        = errors.New("store: not found")
	ErrSandboxFull     = errors.New("store: too many sandbox sessions")
	ErrPaymentLimit    = errors.New("store: session payment limit reached")
	ErrStaleStatus     = errors.New("store: payment is no longer in the expected status")
	ErrIdempotencyBusy = errors.New("store: a request with this idempotency key is still running")
)

// DB is what both a pool and a transaction offer.
type DB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type Session struct {
	ID        string
	State     string
	Payments  int
	CreatedAt time.Time
	ExpiresAt time.Time
	// The session's endpoint at relay, once it has one, and how its
	// receiver answers.
	WebhookEndpointID *int64
	WebhookMode       string
	// Platform and Reference name a platform's session; both are empty for
	// a visitor's.
	Platform  string
	Reference string
	// What the session started with, in minor units, and how many payments
	// it may make.
	Funds         int64
	MerchantFunds int64
	MaxPayments   int
}

// Webhook receiver modes.
const (
	WebhookOK   = "ok"
	WebhookFail = "fail"
	WebhookHang = "hang"
)

// Usable reports whether the session may be used at t.
func (s Session) Usable(t time.Time) bool { return s.State == SessionActive && t.Before(s.ExpiresAt) }

// Payment is a payment as the API and its events show it.
type Payment struct {
	ID                string         `json:"id"`
	SessionID         string         `json:"-"`
	Amount            int64          `json:"amount"`
	Unit              string         `json:"unit"`
	Scenario          string         `json:"scenario"`
	Description       *string        `json:"description"`
	Status            payment.Status `json:"status"`
	FailureCode       *string        `json:"failure_code"`
	RefundRequestedAt *time.Time     `json:"refund_requested_at"`
	RefundFailureCode *string        `json:"refund_failure_code"`
	CreatedAt         time.Time      `json:"created_at"`
	UpdatedAt         time.Time      `json:"updated_at"`
	// The conveyor workflows carrying the payment and its last refund.
	WorkflowID       *int64 `json:"-"`
	RefundWorkflowID *int64 `json:"-"`
	// Refunds asked for so far.
	Refunds int `json:"-"`
}

type Step struct {
	Status payment.Status `json:"status"`
	Step   string         `json:"step"`
	Detail string         `json:"detail,omitempty"`
	At     time.Time      `json:"at"`
}

type Event struct {
	ID        int64           `json:"-"`
	SessionID string          `json:"-"`
	PublicID  string          `json:"id"`
	Type      string          `json:"type"`
	PaymentID string          `json:"payment_id"`
	Data      json.RawMessage `json:"data"`
	CreatedAt time.Time       `json:"created_at"`
}

// Stored is a response kept for an idempotency key.
type Stored struct {
	RequestHash []byte
	StatusCode  int
	Response    []byte
}

type Store struct {
	pool *pgxpool.Pool
	// IdempotencyWait is how long a request waits for another one holding
	// the same idempotency key.
	IdempotencyWait time.Duration
	// Outbox, if set, is handed every event in the transaction that
	// records it, to send it on: it is sent exactly when it happened.
	Outbox func(ctx context.Context, tx pgx.Tx, ev Event) error
}

func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool, IdempotencyWait: 2 * time.Second} }

func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// Migrate applies the migrations not applied yet.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(58201377412)`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS settle_migrations (version text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
			return err
		}
		files, err := migrations.ReadDir("migrations")
		if err != nil {
			return err
		}
		for _, file := range files {
			tag, err := tx.Exec(ctx, `INSERT INTO settle_migrations(version) VALUES ($1) ON CONFLICT DO NOTHING`, file.Name())
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				continue
			}
			sql, err := migrations.ReadFile("migrations/" + file.Name())
			if err != nil {
				return err
			}
			if _, err = tx.Exec(ctx, string(sql)); err != nil {
				return fmt.Errorf("migration %s: %w", file.Name(), err)
			}
		}
		return nil
	})
}

// Tx runs fn in a transaction and commits it if fn returns nil.
func (s *Store) Tx(ctx context.Context, fn func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, s.pool, fn)
}

func notFound(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

// Sessions

// NewSession is a session to record: a visitor's has a KeyHash, a
// platform's a Platform and Reference instead.
type NewSession struct {
	ID            string
	KeyHash       []byte
	Platform      string
	Reference     string
	TTL           time.Duration
	Funds         int64
	MerchantFunds int64
	MaxPayments   int
}

// CreateSession records a visitor's session in the opening state, unless
// max visitor sessions exist already, expired ones not yet removed
// included.
func (s *Store) CreateSession(ctx context.Context, ns NewSession, max int) (Session, error) {
	var sess Session
	err := s.Tx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(58201377413)`); err != nil {
			return err
		}
		var n int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM settle_sessions WHERE platform IS NULL`).Scan(&n); err != nil {
			return err
		}
		if n >= max {
			return ErrSandboxFull
		}
		var err error
		sess, err = insertSession(ctx, tx, ns)
		return err
	})
	return sess, err
}

// CreatePlatformSession records a platform's session for a reference in
// the opening state and reports true, or returns the session the reference
// has already, in whatever state, and false. A new one is refused while
// max of the platform's sessions exist.
func (s *Store) CreatePlatformSession(ctx context.Context, ns NewSession, max int) (Session, bool, error) {
	var (
		sess    Session
		created bool
	)
	err := s.Tx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(58201377413)`); err != nil {
			return err
		}
		var err error
		sess, err = scanSession(tx.QueryRow(ctx, `SELECT `+sessionColumns+` FROM settle_sessions WHERE platform = $1 AND reference = $2`,
			ns.Platform, ns.Reference))
		if !errors.Is(err, ErrNotFound) {
			return err
		}
		var n int
		if err = tx.QueryRow(ctx, `SELECT count(*) FROM settle_sessions WHERE platform = $1`, ns.Platform).Scan(&n); err != nil {
			return err
		}
		if n >= max {
			return ErrSandboxFull
		}
		sess, err = insertSession(ctx, tx, ns)
		created = err == nil
		return err
	})
	return sess, created, err
}

func insertSession(ctx context.Context, tx pgx.Tx, ns NewSession) (Session, error) {
	var platform, reference *string
	if ns.Platform != "" {
		platform, reference = &ns.Platform, &ns.Reference
	}
	return scanSession(tx.QueryRow(ctx, `INSERT INTO settle_sessions (id, key_hash, platform, reference, funds, merchant_funds, max_payments, expires_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, now() + $8::interval) RETURNING `+sessionColumns,
		ns.ID, ns.KeyHash, platform, reference, ns.Funds, ns.MerchantFunds, ns.MaxPayments, ns.TTL))
}

// SetWebhookEndpoint records an opening session's endpoint at relay unless
// it has one already, and reports whether it did.
func (s *Store) SetWebhookEndpoint(ctx context.Context, id string, endpointID int64) (bool, error) {
	tag, err := s.pool.Exec(ctx, `UPDATE settle_sessions SET webhook_endpoint_id = $2 WHERE id = $1 AND webhook_endpoint_id IS NULL`,
		id, endpointID)
	return err == nil && tag.RowsAffected() == 1, err
}

// SetWebhookMode sets how the session's receiver answers.
func SetWebhookMode(ctx context.Context, db DB, id, mode string) error {
	_, err := db.Exec(ctx, `UPDATE settle_sessions SET webhook_mode = $2 WHERE id = $1`, id, mode)
	return err
}

// ActivateSession marks an opening session active; one active already is
// fine.
func (s *Store) ActivateSession(ctx context.Context, id string) error {
	tag, err := s.pool.Exec(ctx, `UPDATE settle_sessions SET state = 'active' WHERE id = $1 AND state <> 'closing'`, id)
	if err == nil && tag.RowsAffected() == 0 {
		err = ErrNotFound
	}
	return err
}

// EndSession ends an active session now, as if it had expired: no request
// may use it any more, and the sweep closes it once its payments are done.
func (s *Store) EndSession(ctx context.Context, id string) (Session, error) {
	return scanSession(s.pool.QueryRow(ctx, `UPDATE settle_sessions SET expires_at = least(expires_at, now())
		WHERE id = $1 AND state = 'active' RETURNING `+sessionColumns, id))
}

const sessionColumns = `id, state, payments, created_at, expires_at, webhook_endpoint_id, webhook_mode,
	coalesce(platform, ''), coalesce(reference, ''), funds, merchant_funds, max_payments`

func scanSession(row pgx.Row) (Session, error) {
	var sess Session
	err := row.Scan(&sess.ID, &sess.State, &sess.Payments, &sess.CreatedAt, &sess.ExpiresAt, &sess.WebhookEndpointID, &sess.WebhookMode,
		&sess.Platform, &sess.Reference, &sess.Funds, &sess.MerchantFunds, &sess.MaxPayments)
	return sess, notFound(err)
}

// SessionByKey finds the session an API key belongs to.
func (s *Store) SessionByKey(ctx context.Context, keyHash []byte) (Session, error) {
	return scanSession(s.pool.QueryRow(ctx, `SELECT `+sessionColumns+` FROM settle_sessions WHERE key_hash = $1`, keyHash))
}

func (s *Store) Session(ctx context.Context, id string) (Session, error) {
	return scanSession(s.pool.QueryRow(ctx, `SELECT `+sessionColumns+` FROM settle_sessions WHERE id = $1`, id))
}

// LockSession locks a session's row until tx ends. Every change to a
// session's payments takes this lock first, so a session cannot start
// closing while one is under way.
func LockSession(ctx context.Context, tx pgx.Tx, id string) (Session, error) {
	return scanSession(tx.QueryRow(ctx, `SELECT `+sessionColumns+` FROM settle_sessions WHERE id = $1 FOR NO KEY UPDATE`, id))
}

// closable selects sessions that expired grace ago, or that have been
// opening for that long, and have no payment or refund in flight.
const closable = `(s.expires_at < now() - $1::interval OR s.state = 'opening' AND s.created_at < now() - $1::interval)
	AND NOT EXISTS (SELECT 1 FROM settle_payments p WHERE p.session_id = s.id
		AND (p.status = 'processing' OR p.status = 'succeeded' AND p.refund_requested_at IS NOT NULL))`

// ClosableSessions returns up to limit sessions that may close, those
// already closing first.
func (s *Store) ClosableSessions(ctx context.Context, grace time.Duration, limit int) ([]string, error) {
	rows, err := s.pool.Query(ctx, `SELECT s.id FROM settle_sessions s
		WHERE s.state = 'closing' OR `+closable+` ORDER BY s.state = 'closing' DESC, s.expires_at LIMIT $2`, grace, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// BeginClose marks a closable session closing, after which no request may
// change it. It reports whether the session is closing now.
func (s *Store) BeginClose(ctx context.Context, id string, grace time.Duration) (bool, error) {
	var state string
	err := s.pool.QueryRow(ctx, `UPDATE settle_sessions s SET state = 'closing'
		WHERE s.id = $2 AND (s.state = 'closing' OR `+closable+`) RETURNING state`, grace, id).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// DeleteSession removes a closing session and everything it owns, the
// sandbox bank's records of its payments included.
func (s *Store) DeleteSession(ctx context.Context, id string) error {
	return s.Tx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `DELETE FROM settle_sessions WHERE id = $1 AND state = 'closing'`, id)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		_, err = tx.Exec(ctx, `DELETE FROM settle_bank_operations WHERE merchant = $1`, id)
		return err
	})
}

// Idempotency

// ClaimIdempotency inserts the key's row in tx. If another transaction
// holds the key it waits for it, up to IdempotencyWait, and then returns
// what that one stored. A nil Stored means the key is now this
// transaction's, to fill with SaveIdempotency before committing.
func (s *Store) ClaimIdempotency(ctx context.Context, tx pgx.Tx, sessionID, key string, hash []byte) (*Stored, error) {
	if _, err := tx.Exec(ctx, fmt.Sprintf(`SET LOCAL lock_timeout = %d`, max(1, s.IdempotencyWait.Milliseconds()))); err != nil {
		return nil, err
	}
	tag, err := tx.Exec(ctx, `INSERT INTO settle_idempotency (session_id, key, request_hash, status_code, response)
		VALUES ($1, $2, $3, 0, '') ON CONFLICT DO NOTHING`, sessionID, key, hash)
	if pgErr := (*pgconn.PgError)(nil); errors.As(err, &pgErr) && pgErr.Code == "55P03" {
		return nil, ErrIdempotencyBusy
	}
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout TO DEFAULT`); err != nil {
		return nil, err
	}
	if tag.RowsAffected() == 1 {
		return nil, nil
	}
	var st Stored
	err = tx.QueryRow(ctx, `SELECT request_hash, status_code, response FROM settle_idempotency WHERE session_id = $1 AND key = $2`,
		sessionID, key).Scan(&st.RequestHash, &st.StatusCode, &st.Response)
	return &st, err
}

// SaveIdempotency fills the row ClaimIdempotency inserted.
func SaveIdempotency(ctx context.Context, tx pgx.Tx, sessionID, key string, status int, response []byte) error {
	_, err := tx.Exec(ctx, `UPDATE settle_idempotency SET status_code = $3, response = $4 WHERE session_id = $1 AND key = $2`,
		sessionID, key, status, response)
	return err
}

// Payments

const paymentColumns = `id, session_id, amount, scenario, description, status, failure_code, refund_requested_at,
	refund_failure_code, created_at, updated_at, workflow_id, refund_workflow_id, refunds`

func scanPayment(row pgx.Row) (Payment, error) {
	p := Payment{Unit: payment.Unit}
	err := row.Scan(&p.ID, &p.SessionID, &p.Amount, &p.Scenario, &p.Description, &p.Status, &p.FailureCode,
		&p.RefundRequestedAt, &p.RefundFailureCode, &p.CreatedAt, &p.UpdatedAt, &p.WorkflowID, &p.RefundWorkflowID, &p.Refunds)
	return p, notFound(err)
}

// CreatePayment records a payment awaiting confirmation, counting it
// against the session's limit.
func CreatePayment(ctx context.Context, tx pgx.Tx, sessionID string, amount int64, scenario payment.Scenario, description *string) (Payment, error) {
	tag, err := tx.Exec(ctx, `UPDATE settle_sessions SET payments = payments + 1 WHERE id = $1 AND payments < max_payments`, sessionID)
	if err != nil {
		return Payment{}, err
	}
	if tag.RowsAffected() == 0 {
		return Payment{}, ErrPaymentLimit
	}
	p, err := scanPayment(tx.QueryRow(ctx, `INSERT INTO settle_payments (id, session_id, amount, scenario, description, status)
		VALUES ($1, $2, $3, $4, $5, $6) RETURNING `+paymentColumns,
		payment.NewID(), sessionID, amount, scenario, description, payment.RequiresConfirmation))
	if err != nil {
		return Payment{}, err
	}
	return p, AddStep(ctx, tx, p.ID, p.Status, "created", "")
}

// LockPayment reads a session's payment and locks it until tx ends.
func LockPayment(ctx context.Context, tx pgx.Tx, sessionID, id string) (Payment, error) {
	return scanPayment(tx.QueryRow(ctx, `SELECT `+paymentColumns+` FROM settle_payments
		WHERE id = $1 AND session_id = $2 FOR UPDATE`, id, sessionID))
}

// SetWorkflow records the conveyor workflow that carries a payment or, with
// refund, its refund.
func SetWorkflow(ctx context.Context, tx pgx.Tx, id string, workflowID int64, refund bool) error {
	column := "workflow_id"
	if refund {
		column = "refund_workflow_id"
	}
	_, err := tx.Exec(ctx, `UPDATE settle_payments SET `+column+` = $2 WHERE id = $1`, id, workflowID)
	return err
}

// SetFailureCode records why a processing payment is failing, before the
// saga has undone what it did and marks it failed.
func SetFailureCode(ctx context.Context, db DB, id, code string) error {
	_, err := db.Exec(ctx, `UPDATE settle_payments SET failure_code = $2, updated_at = now() WHERE id = $1 AND status = 'processing'`, id, code)
	return err
}

// SetRefundFailureCode records why a refund under way is failing.
func SetRefundFailureCode(ctx context.Context, db DB, id, code string) error {
	_, err := db.Exec(ctx, `UPDATE settle_payments SET refund_failure_code = $2, updated_at = now()
		WHERE id = $1 AND status = 'succeeded' AND refund_requested_at IS NOT NULL`, id, code)
	return err
}

// EndFailedRefund ends a refund under way that did not happen: the payment
// stays succeeded, may be refunded again, and keeps the reason, defaultCode
// if none was recorded. It reports whether a refund was under way.
func (s *Store) EndFailedRefund(ctx context.Context, tx pgx.Tx, id, defaultCode string) (bool, error) {
	p, err := scanPayment(tx.QueryRow(ctx, `UPDATE settle_payments
		SET refund_requested_at = NULL, refund_failure_code = coalesce(refund_failure_code, $2), updated_at = now()
		WHERE id = $1 AND status = 'succeeded' AND refund_requested_at IS NOT NULL RETURNING `+paymentColumns, id, defaultCode))
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err = AddStep(ctx, tx, id, p.Status, "refund_failed", *p.RefundFailureCode); err != nil {
		return false, err
	}
	return true, s.addEvent(ctx, tx, EventRefundFailed, p)
}

// Event types: a payment's outcomes, and a refund that did not happen.
const (
	EventSucceeded    = "payment.succeeded"
	EventFailed       = "payment.failed"
	EventRefunded     = "payment.refunded"
	EventRefundFailed = "payment.refund_failed"
)

// EventTypes lists every event type.
var EventTypes = []string{EventSucceeded, EventFailed, EventRefunded, EventRefundFailed}

// Transition moves a payment from one status to the next, records the step
// and, for an outcome a merchant cares about, an event. It fails with
// ErrStaleStatus if the payment is no longer in from.
func (s *Store) Transition(ctx context.Context, tx pgx.Tx, id string, from, to payment.Status, step, detail string, failureCode *string) (Payment, error) {
	if !payment.CanTransition(from, to) {
		return Payment{}, fmt.Errorf("store: no transition from %s to %s", from, to)
	}
	p, err := scanPayment(tx.QueryRow(ctx, `UPDATE settle_payments SET status = $3, failure_code = coalesce($4, failure_code), updated_at = now()
		WHERE id = $1 AND status = $2 RETURNING `+paymentColumns, id, from, to, failureCode))
	if errors.Is(err, ErrNotFound) {
		return Payment{}, ErrStaleStatus
	}
	if err != nil {
		return Payment{}, err
	}
	if err = AddStep(ctx, tx, id, to, step, detail); err != nil {
		return Payment{}, err
	}
	switch to {
	case payment.Succeeded, payment.Failed, payment.Refunded:
		err = s.addEvent(ctx, tx, "payment."+string(to), p)
	}
	return p, err
}

// RequestRefund marks a succeeded payment as being refunded.
func RequestRefund(ctx context.Context, tx pgx.Tx, id string) (Payment, error) {
	p, err := scanPayment(tx.QueryRow(ctx, `UPDATE settle_payments
		SET refund_requested_at = now(), refund_failure_code = NULL, refunds = refunds + 1, updated_at = now()
		WHERE id = $1 AND status = 'succeeded' AND refund_requested_at IS NULL RETURNING `+paymentColumns, id))
	if errors.Is(err, ErrNotFound) {
		return Payment{}, ErrStaleStatus
	}
	if err != nil {
		return Payment{}, err
	}
	return p, AddStep(ctx, tx, id, p.Status, "refund_requested", "")
}

// AddStep records a step in a payment's timeline.
func AddStep(ctx context.Context, db DB, id string, status payment.Status, step, detail string) error {
	_, err := db.Exec(ctx, `INSERT INTO settle_timeline (payment_id, status, step, detail) VALUES ($1, $2, $3, $4)`, id, status, step, detail)
	return err
}

func (s *Store) addEvent(ctx context.Context, tx pgx.Tx, typ string, p Payment) error {
	data, err := json.Marshal(p)
	if err != nil {
		return err
	}
	ev := Event{SessionID: p.SessionID, PublicID: "evt_" + payment.RandomString(20), Type: typ, PaymentID: p.ID}
	err = tx.QueryRow(ctx, `INSERT INTO settle_events (public_id, session_id, type, payment_id, data) VALUES ($1, $2, $3, $4, $5)
		RETURNING id, data, created_at`, ev.PublicID, ev.SessionID, typ, p.ID, data).Scan(&ev.ID, &ev.Data, &ev.CreatedAt)
	if err != nil || s.Outbox == nil {
		return err
	}
	return s.Outbox(ctx, tx, ev)
}

// PaymentByID reads a payment, whatever its session.
func PaymentByID(ctx context.Context, db DB, id string) (Payment, error) {
	return scanPayment(db.QueryRow(ctx, `SELECT `+paymentColumns+` FROM settle_payments WHERE id = $1`, id))
}

// Payment reads one of a session's payments.

func (s *Store) Payment(ctx context.Context, sessionID, id string) (Payment, error) {
	return scanPayment(s.pool.QueryRow(ctx, `SELECT `+paymentColumns+` FROM settle_payments WHERE id = $1 AND session_id = $2`, id, sessionID))
}

// Payments lists a session's latest payments, newest first.
func (s *Store) Payments(ctx context.Context, sessionID string, limit int) ([]Payment, error) {
	ps, _, err := s.PaymentsPage(ctx, sessionID, limit, "")
	return ps, err
}

// PaymentsPage lists up to limit of a session's payments, newest first,
// starting after the payment with ID after if it is not empty, and tells
// whether more follow. A payment after that is not the session's is
// ErrNotFound.
func (s *Store) PaymentsPage(ctx context.Context, sessionID string, limit int, after string) ([]Payment, bool, error) {
	if after != "" {
		if _, err := s.Payment(ctx, sessionID, after); err != nil {
			return nil, false, err
		}
	}
	rows, err := s.pool.Query(ctx, `SELECT `+paymentColumns+` FROM settle_payments WHERE session_id = $1
		AND ($3 = '' OR (created_at, id) < (SELECT created_at, id FROM settle_payments WHERE id = $3))
		ORDER BY created_at DESC, id DESC LIMIT $2`, sessionID, limit+1, after)
	if err != nil {
		return nil, false, err
	}
	ps, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Payment, error) { return scanPayment(row) })
	if err != nil || len(ps) <= limit {
		return ps, false, err
	}
	return ps[:limit], true, nil
}

// Timeline returns a payment's steps, oldest first.
func Timeline(ctx context.Context, db DB, id string) ([]Step, error) {
	rows, err := db.Query(ctx, `SELECT status, step, detail, at FROM settle_timeline WHERE payment_id = $1 ORDER BY id`, id)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Step, error) {
		var st Step
		err := row.Scan(&st.Status, &st.Step, &st.Detail, &st.At)
		return st, err
	})
}

// Events lists a session's events after the one with public ID after
// (from the start if empty), oldest first.
func (s *Store) Events(ctx context.Context, sessionID, after string, limit int) ([]Event, error) {
	rows, err := s.pool.Query(ctx, `SELECT id, public_id, type, payment_id, data, created_at FROM settle_events
		WHERE session_id = $1 AND id > coalesce((SELECT id FROM settle_events WHERE public_id = $2 AND session_id = $1), 0)
		ORDER BY id LIMIT $3`, sessionID, after, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Event, error) {
		var e Event
		err := row.Scan(&e.ID, &e.PublicID, &e.Type, &e.PaymentID, &e.Data, &e.CreatedAt)
		return e, err
	})
}

// AllSessions lists every session.
func AllSessions(ctx context.Context, db DB) ([]Session, error) {
	rows, err := db.Query(ctx, `SELECT `+sessionColumns+` FROM settle_sessions`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Session, error) { return scanSession(row) })
}

// AllPayments lists every payment of every session.
func AllPayments(ctx context.Context, db DB) ([]Payment, error) {
	rows, err := db.Query(ctx, `SELECT `+paymentColumns+` FROM settle_payments`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Payment, error) { return scanPayment(row) })
}

// PrepareLateRefund readies a succeeded payment for a refund found done
// after the fact: no refund failure is kept, and the refund has a time.
func PrepareLateRefund(ctx context.Context, tx pgx.Tx, id string) error {
	_, err := tx.Exec(ctx, `UPDATE settle_payments SET refund_failure_code = NULL, refund_requested_at = coalesce(refund_requested_at, now())
		WHERE id = $1 AND status = 'succeeded'`, id)
	return err
}
