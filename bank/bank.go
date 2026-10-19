// Package bank is the sandbox's bank: the acquirer that approves or declines
// charges and gives refunds. It runs inside settle but is reached only over
// HTTP, and it keeps its own books, so that it fails the way a remote bank
// does: it may take its time, or charge and never answer.
//
// Every operation is named by the caller's reference. Sending it again
// returns what the bank decided the first time, and a lookup by reference
// always gives a definite answer: the bank either has the operation or never
// will under that reference until it is sent. That is how a caller that saw
// no answer learns whether it was charged.
package bank

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/Easlkad/settle/payment"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	Charge = "charge"
	Refund = "refund"

	Approved = "approved"
	Declined = "declined"
)

// Decline codes.
const (
	CardDeclined      = "card_declined"
	InsufficientFunds = "insufficient_funds"
	ChargeNotFound    = "charge_not_found"
	ChargeNotApproved = "charge_not_approved"
	AlreadyRefunded   = "already_refunded"
	ExceedsCharge     = "exceeds_charge"
)

// Operation is a charge or a refund as the bank keeps it.
type Operation struct {
	ID          string    `json:"id"`
	Kind        string    `json:"kind"`
	Merchant    string    `json:"merchant"`
	ChargeID    *string   `json:"charge_id,omitempty"`
	Amount      int64     `json:"amount"`
	Scenario    string    `json:"scenario"`
	Status      string    `json:"status"`
	DeclineCode *string   `json:"decline_code,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
}

// ChargeRequest asks for a charge. Scenario stands in for the card.
type ChargeRequest struct {
	ID       string `json:"id"`
	Merchant string `json:"merchant"`
	Amount   int64  `json:"amount"`
	Scenario string `json:"scenario"`
}

// RefundRequest asks for part or all of an approved charge back.
type RefundRequest struct {
	ID       string `json:"id"`
	ChargeID string `json:"charge_id"`
	Merchant string `json:"merchant"`
	Amount   int64  `json:"amount"`
}

// Config sets how the bank misbehaves.
type Config struct {
	// Slow is how long the bank_slow scenario takes to answer.
	Slow time.Duration
	// Hang is the longest the bank_timeout scenario keeps a request
	// unanswered. It answers nothing after that either: the caller is
	// expected to have given up long before.
	Hang time.Duration
}

var DefaultConfig = Config{Slow: 1500 * time.Millisecond, Hang: 30 * time.Second}

// Server is the bank's HTTP API:
//
//	POST /charges          ChargeRequest → Operation
//	GET  /charges/{id}     Operation, or 404
//	POST /refunds          RefundRequest → Operation
//	GET  /refunds/{id}     Operation, or 404
//
// A request for a reference the bank already has answers what it decided,
// at once; one that differs from it answers 409.
type Server struct {
	Config
	pool *pgxpool.Pool
}

func NewServer(pool *pgxpool.Pool, cfg Config) *Server { return &Server{Config: cfg, pool: pool} }

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /charges", s.charge)
	mux.HandleFunc("POST /refunds", s.refund)
	mux.HandleFunc("GET /charges/{id}", s.lookup(Charge))
	mux.HandleFunc("GET /refunds/{id}", s.lookup(Refund))
	return mux
}

const columns = `id, kind, merchant, charge_id, amount, scenario, status, decline_code, created_at`

func scan(row pgx.Row) (Operation, error) {
	var op Operation
	err := row.Scan(&op.ID, &op.Kind, &op.Merchant, &op.ChargeID, &op.Amount, &op.Scenario, &op.Status, &op.DeclineCode, &op.CreatedAt)
	return op, err
}

func (s *Server) get(ctx context.Context, id string) (Operation, error) {
	return scan(s.pool.QueryRow(ctx, `SELECT `+columns+` FROM settle_bank_operations WHERE id = $1`, id))
}

// record inserts op unless its reference exists, and returns what the bank
// has under it now, and whether that was made by this call.
func (s *Server) record(ctx context.Context, op Operation) (Operation, bool, error) {
	tag, err := s.pool.Exec(ctx, `INSERT INTO settle_bank_operations (id, kind, merchant, charge_id, amount, scenario, status, decline_code)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT DO NOTHING`,
		op.ID, op.Kind, op.Merchant, op.ChargeID, op.Amount, op.Scenario, op.Status, op.DeclineCode)
	if err != nil {
		return Operation{}, false, err
	}
	got, err := s.get(ctx, op.ID)
	return got, tag.RowsAffected() == 1, err
}

func decline(code string) (string, *string) { return Declined, &code }

func (s *Server) charge(w http.ResponseWriter, r *http.Request) {
	var req ChargeRequest
	if !decode(w, r, &req) {
		return
	}
	if req.ID == "" || req.Merchant == "" || req.Amount <= 0 || !payment.Scenario(req.Scenario).Valid() {
		reply(w, http.StatusBadRequest, map[string]string{"error": "invalid_request"})
		return
	}
	op := Operation{ID: req.ID, Kind: Charge, Merchant: req.Merchant, Amount: req.Amount, Scenario: req.Scenario, Status: Approved}
	switch payment.Scenario(req.Scenario) {
	case payment.ScenarioDeclined:
		op.Status, op.DeclineCode = decline(CardDeclined)
	case payment.ScenarioInsufficientFunds:
		op.Status, op.DeclineCode = decline(InsufficientFunds)
	}
	got, made, err := s.record(r.Context(), op)
	if err != nil {
		reply(w, http.StatusInternalServerError, map[string]string{"error": "internal"})
		return
	}
	s.answer(w, r, got, made, got.Kind == Charge && got.Merchant == req.Merchant && got.Amount == req.Amount && got.Scenario == req.Scenario)
}

func (s *Server) refund(w http.ResponseWriter, r *http.Request) {
	var req RefundRequest
	if !decode(w, r, &req) {
		return
	}
	if req.ID == "" || req.ChargeID == "" || req.Merchant == "" || req.Amount <= 0 {
		reply(w, http.StatusBadRequest, map[string]string{"error": "invalid_request"})
		return
	}
	if op, err := s.get(r.Context(), req.ID); err == nil {
		s.answer(w, r, op, false, sameRefund(op, req))
		return
	} else if !errors.Is(err, pgx.ErrNoRows) {
		reply(w, http.StatusInternalServerError, map[string]string{"error": "internal"})
		return
	}
	op := Operation{ID: req.ID, Kind: Refund, Merchant: req.Merchant, ChargeID: &req.ChargeID, Amount: req.Amount, Status: Approved}
	charge, err := s.get(r.Context(), req.ChargeID)
	switch {
	case errors.Is(err, pgx.ErrNoRows) || err == nil && (charge.Kind != Charge || charge.Merchant != req.Merchant):
		// A refund of an unknown charge is declined, but not recorded: it
		// would point at nothing.
		code := ChargeNotFound
		reply(w, http.StatusOK, Operation{ID: req.ID, Kind: Refund, Merchant: req.Merchant, ChargeID: &req.ChargeID,
			Amount: req.Amount, Status: Declined, DeclineCode: &code})
		return
	case err != nil:
		reply(w, http.StatusInternalServerError, map[string]string{"error": "internal"})
		return
	case charge.Status != Approved:
		op.Status, op.DeclineCode = decline(ChargeNotApproved)
	case req.Amount > charge.Amount:
		op.Status, op.DeclineCode = decline(ExceedsCharge)
	}
	// A refund behaves as the charge's card did: slow, or unanswered once.
	op.Scenario = charge.Scenario
	got, made, err := s.record(r.Context(), op)
	if errors.Is(err, pgx.ErrNoRows) {
		// The insert hit the one approved refund a charge may have, under
		// another reference.
		op.Status, op.DeclineCode = decline(AlreadyRefunded)
		got, made, err = s.record(r.Context(), op)
	}
	if err != nil {
		reply(w, http.StatusInternalServerError, map[string]string{"error": "internal"})
		return
	}
	s.answer(w, r, got, made, sameRefund(got, req))
}

func sameRefund(got Operation, req RefundRequest) bool {
	return got.Kind == Refund && got.Merchant == req.Merchant && got.Amount == req.Amount &&
		got.ChargeID != nil && *got.ChargeID == req.ChargeID
}

// answer replies with what the bank has under a reference: a conflict if
// the request does not match it. Only the request that made the operation
// is slowed down or left unanswered, as its scenario says; one that repeats
// it gets the answer at once.
func (s *Server) answer(w http.ResponseWriter, r *http.Request, op Operation, made, same bool) {
	if !same {
		reply(w, http.StatusConflict, map[string]string{"error": "reference_reused"})
		return
	}
	if !made {
		reply(w, http.StatusOK, op)
		return
	}
	switch payment.Scenario(op.Scenario) {
	case payment.ScenarioBankSlow:
		select {
		case <-time.After(s.Slow):
		case <-r.Context().Done():
			return
		}
	case payment.ScenarioBankTimeout:
		// The operation is on the books, but the answer never leaves.
		select {
		case <-time.After(s.Hang):
		case <-r.Context().Done():
		}
		panic(http.ErrAbortHandler)
	}

	reply(w, http.StatusOK, op)
}

func (s *Server) lookup(kind string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		op, err := s.get(r.Context(), r.PathValue("id"))
		switch {
		case errors.Is(err, pgx.ErrNoRows) || err == nil && op.Kind != kind:
			reply(w, http.StatusNotFound, map[string]string{"error": "not_found"})
		case err != nil:
			reply(w, http.StatusInternalServerError, map[string]string{"error": "internal"})
		default:
			reply(w, http.StatusOK, op)
		}
	}
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		reply(w, http.StatusBadRequest, map[string]string{"error": "invalid_json"})
		return false
	}
	return true
}

func reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}
