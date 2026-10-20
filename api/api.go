// Package api is settle's JSON payment API under /v1/. A sandbox session
// is opened without credentials and returns an API key; every other route
// needs that key as a bearer token.
//
// Requests that change something take an Idempotency-Key header. Their
// effects and the response are committed in one transaction, so a key's
// stored response exists exactly when its effects do; a request repeating
// the key gets that response back, and one arriving while the first is
// still running waits for it.
package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Easlkad/settle/fault"
	"github.com/Easlkad/settle/ledger"
	"github.com/Easlkad/settle/payment"
	"github.com/Easlkad/settle/reconcile"
	"github.com/Easlkad/settle/sandbox"
	"github.com/Easlkad/settle/store"
	"github.com/Easlkad/settle/webhook"
	"github.com/Easlkad/throttle"
	"github.com/Easlkad/throttle/throttlehttp"
	"github.com/jackc/pgx/v5"
)

const maxBody = 16 << 10

// Notice is said wherever a visitor might take the sandbox for a real
// payment service.
const Notice = "Sandbox: play money only. No real payments, no card data."

// Saga starts the work a confirmed payment or a requested refund needs,
// inside the transaction that records it: if that transaction does not
// commit, the work never starts.
type Saga interface {
	StartPayment(ctx context.Context, tx pgx.Tx, p store.Payment) error
	StartRefund(ctx context.Context, tx pgx.Tx, p store.Payment) error
}

// Options are the API's parts besides payments. Each may be left out.
type Options struct {
	// Saga starts confirmed payments and requested refunds; without it
	// they wait in processing.
	Saga Saga
	// Webhooks shows a session its endpoint, deliveries and receiver.
	Webhooks *webhook.Hub
	// Reconciler shows the last reconciliation and runs one on request,
	// at most once every ReconcileCooldown across all sessions.
	Reconciler        *reconcile.Reconciler
	ReconcileCooldown time.Duration
	// Faults kills the ledger's leader in the middle of a payment, once
	// the payment's hold is placed, waiting for that up to FaultWait.
	Faults    *fault.Ledger
	FaultWait time.Duration
	// SessionLimit limits opening sessions per client, keyed by ClientKey
	// (default the peer address); nil for no limit. Without it one visitor
	// could take every session the sandbox has.
	SessionLimit throttle.Limiter
	ClientKey    throttlehttp.KeyFunc
}

type server struct {
	Options
	sandbox *sandbox.Manager
	store   *store.Store
	logger  *slog.Logger
	now     func() time.Time
}

// New returns the handler for /v1/.
func New(sb *sandbox.Manager, logger *slog.Logger, o Options) http.Handler {
	s := &server{Options: o, sandbox: sb, store: sb.Store(), logger: logger, now: time.Now}
	mux := http.NewServeMux()
	route := func(path string, methods map[string]http.HandlerFunc) {
		for method, h := range methods {
			mux.HandleFunc(method+" "+path, h)
		}
		mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) {
			writeError(w, newError(http.StatusMethodNotAllowed, typeInvalidRequest, "method_not_allowed", r.Method+" is not allowed here"))
		})
	}
	route("/v1/sessions", map[string]http.HandlerFunc{"POST": s.limitSessions(s.openSession)})
	route("/v1/platform/sessions", map[string]http.HandlerFunc{"POST": s.platformAuth(s.openPlatformSession)})
	route("/v1/session", map[string]http.HandlerFunc{"GET": s.auth(s.getSession)})
	route("/v1/session/end", map[string]http.HandlerFunc{"POST": s.auth(s.endSession)})
	route("/v1/payments", map[string]http.HandlerFunc{"GET": s.auth(s.listPayments), "POST": s.auth(s.mutate(s.createPayment))})
	route("/v1/payments/{id}", map[string]http.HandlerFunc{"GET": s.auth(s.getPayment)})
	route("/v1/payments/{id}/confirm", map[string]http.HandlerFunc{"POST": s.auth(s.mutate(s.confirmPayment))})
	route("/v1/payments/{id}/refund", map[string]http.HandlerFunc{"POST": s.auth(s.mutate(s.refundPayment))})
	route("/v1/balance", map[string]http.HandlerFunc{"GET": s.auth(s.balance)})
	route("/v1/events", map[string]http.HandlerFunc{"GET": s.auth(s.listEvents)})
	route("/v1/ledger", map[string]http.HandlerFunc{"GET": s.auth(s.ledger)})
	if o.Faults != nil {
		route("/v1/faults/ledger-leader", map[string]http.HandlerFunc{"POST": s.auth(s.killLeader)})
	}
	if o.Webhooks != nil {
		route("/v1/webhooks", map[string]http.HandlerFunc{"GET": s.auth(s.webhooks)})
		route("/v1/webhooks/receiver", map[string]http.HandlerFunc{"POST": s.auth(s.mutate(s.setReceiver))})
		route("/v1/webhooks/deliveries/{id}/resend", map[string]http.HandlerFunc{"POST": s.auth(s.mutate(s.resend))})
	}
	if o.Reconciler != nil {
		route("/v1/reconciliation", map[string]http.HandlerFunc{"GET": s.auth(s.reconciliation), "POST": s.auth(s.reconcile)})
	}
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, newError(http.StatusNotFound, typeNotFound, "route_not_found", "no such route"))
	})
	return mux
}

func (s *server) internal(w http.ResponseWriter, r *http.Request, err error) {
	s.logger.Error("api", "method", r.Method, "path", r.URL.Path, "err", err)
	writeError(w, errInternal)
}

// Authentication

type sessionKey struct{}

func sessionOf(r *http.Request) store.Session { return r.Context().Value(sessionKey{}).(store.Session) }

func (s *server) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("WWW-Authenticate", `Bearer realm="settle sandbox"`)
		key, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || key == "" {
			writeError(w, newError(http.StatusUnauthorized, typeAuthentication, "missing_api_key",
				"send your sandbox key as Authorization: Bearer "+sandbox.KeyPrefix+"..."))
			return
		}
		invalid := newError(http.StatusUnauthorized, typeAuthentication, "invalid_api_key", "this API key is not valid")
		var (
			sess store.Session
			err  error
		)
		switch named := r.Header.Get(SessionHeader); {
		case sandbox.ValidPlatformKey(key):
			p, ok := s.sandbox.PlatformByKey(key)
			if !ok {
				writeError(w, invalid)
				return
			}
			if named == "" {
				writeError(w, newError(http.StatusBadRequest, typeInvalidRequest, "missing_session_header",
					"a platform key acts on one of its sessions: name it in the "+SessionHeader+" header"))
				return
			}
			if sess, err = s.store.Session(r.Context(), named); err == nil && sess.Platform != p.Name {
				err = store.ErrNotFound
			}
			if errors.Is(err, store.ErrNotFound) {
				writeError(w, newError(http.StatusNotFound, typeNotFound, "session_not_found", "this platform has no such session"))
				return
			}
		case !sandbox.ValidKey(key):
			writeError(w, invalid)
			return
		case named != "":
			writeError(w, newError(http.StatusBadRequest, typeInvalidRequest, "session_header_not_allowed",
				"a session key acts on its own session; "+SessionHeader+" is for platform keys"))
			return
		default:
			sess, err = s.store.SessionByKey(r.Context(), sandbox.HashKey(key))
			if errors.Is(err, store.ErrNotFound) {
				writeError(w, invalid)
				return
			}
		}
		if err != nil {
			s.internal(w, r, err)
			return
		}
		if !sess.Usable(s.now()) {
			writeError(w, errSessionExpired)
			return
		}
		w.Header().Del("WWW-Authenticate")
		next(w, r.WithContext(context.WithValue(r.Context(), sessionKey{}, sess)))
	}
}

var errSessionExpired = newError(http.StatusUnauthorized, typeAuthentication, "session_expired",
	"this sandbox session has ended; open a new one")

// SessionHeader names the session a platform key acts on.
const SessionHeader = "Settle-Session"

type platformKey struct{}

// platformAuth admits a platform's key alone, for the routes that are not
// about one of its sessions.
func (s *server) platformAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("WWW-Authenticate", `Bearer realm="settle platforms"`)
		key, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		p, ok := sandbox.Platform{}, sandbox.ValidPlatformKey(key)
		if ok {
			p, ok = s.sandbox.PlatformByKey(key)
		}
		if !ok {
			writeError(w, newError(http.StatusUnauthorized, typeAuthentication, "invalid_platform_key",
				"send a platform key as Authorization: Bearer "+sandbox.PlatformKeyPrefix+"..."))
			return
		}
		w.Header().Del("WWW-Authenticate")
		next(w, r.WithContext(context.WithValue(r.Context(), platformKey{}, p)))
	}
}

// Mutations and idempotency

// mutation changes a session's payments inside tx and returns the status
// and body to answer with. An *Error it returns is the answer too, and is
// kept for the idempotency key; any other error answers 500 and keeps
// nothing, so the request can be retried.
type mutation func(ctx context.Context, tx pgx.Tx, sess store.Session, r *http.Request, body []byte) (int, any, error)

func (s *server) mutate(fn mutation) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, e := readBody(w, r)
		if e != nil {
			writeError(w, e)
			return
		}
		key := r.Header.Get("Idempotency-Key")
		if _, sent := r.Header["Idempotency-Key"]; sent && !validIdempotencyKey(key) {
			writeError(w, &Error{Status: http.StatusBadRequest, Type: typeIdempotency, Code: "invalid_idempotency_key",
				Message: "Idempotency-Key must be 1 to 255 printable ASCII characters without spaces"})
			return
		}
		sum := sha256.Sum256(bytes.Join([][]byte{[]byte(r.Method), []byte(r.URL.Path), body}, []byte{'\n'}))
		sess := sessionOf(r)

		var (
			status   int
			response []byte
			replayed bool
		)
		err := s.store.Tx(r.Context(), func(tx pgx.Tx) error {
			if key != "" {
				st, err := s.store.ClaimIdempotency(r.Context(), tx, sess.ID, key, sum[:])
				if err != nil {
					return err
				}
				if st != nil {
					if !bytes.Equal(st.RequestHash, sum[:]) {
						return &Error{Status: http.StatusUnprocessableEntity, Type: typeIdempotency, Code: "idempotency_key_reused",
							Message: "this Idempotency-Key was used for a different request; use a new key"}
					}
					status, response, replayed = st.StatusCode, st.Response, true
					return nil
				}
			}
			locked, err := store.LockSession(r.Context(), tx, sess.ID)
			if err != nil && !errors.Is(err, store.ErrNotFound) {
				return err
			}
			if err != nil || !locked.Usable(s.now()) {
				return errSessionExpired
			}
			if _, err = tx.Exec(r.Context(), `SAVEPOINT mutation`); err != nil {
				return err
			}
			code, out, err := fn(r.Context(), tx, locked, r, body)
			if e := (*Error)(nil); errors.As(err, &e) {
				if _, err = tx.Exec(r.Context(), `ROLLBACK TO SAVEPOINT mutation`); err != nil {
					return err
				}
				code, out = e.Status, errorBody{e}
			} else if err != nil {
				return err
			}
			status = code
			if response, err = json.Marshal(out); err != nil {
				return err
			}
			if key != "" {
				return store.SaveIdempotency(r.Context(), tx, sess.ID, key, status, response)
			}
			return nil
		})
		e = nil
		switch {
		case errors.As(err, &e):
			writeError(w, e)
		case errors.Is(err, store.ErrIdempotencyBusy):
			writeError(w, &Error{Status: http.StatusConflict, Type: typeIdempotency, Code: "idempotency_in_progress",
				Message: "a request with this Idempotency-Key is still running; retry shortly"})
		case err != nil:
			s.internal(w, r, err)
		default:
			if replayed {
				w.Header().Set("Idempotent-Replayed", "true")
			}
			writeRaw(w, status, response)
		}
	}
}

// Sessions

type sessionView struct {
	ID            string    `json:"id"`
	APIKey        string    `json:"api_key,omitempty"`
	ExpiresAt     time.Time `json:"expires_at"`
	PaymentsUsed  int       `json:"payments_used"`
	PaymentsLimit int       `json:"payments_limit"`
	Unit          string    `json:"unit"`
	StartingFunds int64     `json:"starting_funds"`
	MerchantFunds int64     `json:"merchant_starting_funds"`
	FeePercent    int64     `json:"fee_percent"`
	WebhookMode   string    `json:"webhook_receiver_mode,omitempty"`
	// A platform's session names its platform and reference. Opening it
	// shows its webhook endpoint too, with the secret to verify with.
	Platform  string            `json:"platform,omitempty"`
	Reference string            `json:"reference,omitempty"`
	Webhook   *webhook.Endpoint `json:"webhook,omitempty"`
	Notice    string            `json:"notice"`
}

func (s *server) sessionView(sess store.Session) sessionView {
	v := sessionView{ID: sess.ID, ExpiresAt: sess.ExpiresAt, PaymentsUsed: sess.Payments, PaymentsLimit: sess.MaxPayments,
		Unit: payment.Unit, StartingFunds: sess.Funds, MerchantFunds: sess.MerchantFunds, FeePercent: payment.FeePercent,
		WebhookMode: sess.WebhookMode, Platform: sess.Platform, Reference: sess.Reference, Notice: Notice}
	if sess.Platform != "" {
		// Its receiver is the platform's, not settle's.
		v.WebhookMode = ""
	}
	return v
}

// readBody reads a request's body, refusing one too large or carrying
// card data.
func readBody(w http.ResponseWriter, r *http.Request) ([]byte, *Error) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		return nil, errBodyTooLarge
	}
	if hasCardData(body) {
		return nil, errCardData
	}
	return body, nil
}

// limitSessions applies SessionLimit to next. A refusal says when to try
// again in Retry-After, like every other limit of the API.
func (s *server) limitSessions(next http.HandlerFunc) http.HandlerFunc {
	if s.SessionLimit == nil {
		return next
	}
	key := s.ClientKey
	if key == nil {
		key = throttlehttp.RemoteIP
	}
	denied := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeError(w, newError(http.StatusTooManyRequests, typeLimit, "session_rate_limited",
			"too many sessions were opened from this address; keep using yours, or try again later"))
	})
	return throttlehttp.Middleware(s.SessionLimit, throttlehttp.WithKey(key), throttlehttp.WithDeniedHandler(denied))(next).ServeHTTP
}

func (s *server) openSession(w http.ResponseWriter, r *http.Request) {
	body, e := readBody(w, r)
	if e != nil {
		writeError(w, e)
		return
	}
	if _, e := parseObject(body); e != nil {
		writeError(w, e)
		return
	}
	sess, key, err := s.sandbox.Open(r.Context())
	switch {
	case errors.Is(err, store.ErrSandboxFull):
		writeError(w, newError(http.StatusServiceUnavailable, typeLimit, "sandbox_full", "the sandbox is full; try again in a few minutes"))
		return
	case errors.Is(err, sandbox.ErrLedger):
		s.logger.Warn("open session", "err", err)
		writeError(w, errLedgerUnavailable)
		return
	case err != nil:
		s.internal(w, r, err)
		return
	}
	v := s.sessionView(sess)
	v.APIKey = key
	writeJSON(w, http.StatusCreated, v)
}

// openPlatformSession opens the platform's session for a reference, or
// shows the one it has: 201 when opened, 200 when it was there. A session
// left opening by a failed call is finished, so the call may be repeated
// until it succeeds; one that has ended answers 409.
func (s *server) openPlatformSession(w http.ResponseWriter, r *http.Request) {
	body, e := readBody(w, r)
	if e != nil {
		writeError(w, e)
		return
	}
	ref, e := parseReference(body)
	if e != nil {
		writeError(w, e)
		return
	}
	p := r.Context().Value(platformKey{}).(sandbox.Platform)
	sess, created, err := s.sandbox.OpenPlatform(r.Context(), p, ref)
	switch {
	case errors.Is(err, sandbox.ErrSessionEnded):
		writeError(w, newError(http.StatusConflict, typeConflict, "session_ended",
			"the session for this reference has ended; use a new reference"))
		return
	case errors.Is(err, store.ErrSandboxFull):
		writeError(w, newError(http.StatusServiceUnavailable, typeLimit, "platform_sessions_full",
			"this platform has all the sessions it may at once; wait for one to end"))
		return
	case errors.Is(err, sandbox.ErrLedger):
		s.logger.Warn("open platform session", "err", err)
		writeError(w, errLedgerUnavailable)
		return
	case err != nil:
		s.internal(w, r, err)
		return
	}
	v := s.sessionView(sess)
	if s.Webhooks != nil && sess.WebhookEndpointID != nil {
		ep, err := s.Webhooks.Endpoint(r.Context(), *sess.WebhookEndpointID)
		if err != nil {
			s.internal(w, r, err)
			return
		}
		v.Webhook = &ep
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	writeJSON(w, status, v)
}

func (s *server) getSession(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.sessionView(sessionOf(r)))
}

// endSession ends the session now, as a platform does once its sale is
// over: the key stops working for it, and the sweep closes it as it would
// an expired one, once its payments are done.
func (s *server) endSession(w http.ResponseWriter, r *http.Request) {
	sess, err := s.store.EndSession(r.Context(), sessionOf(r).ID)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, errSessionExpired)
		return
	}
	if err != nil {
		s.internal(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, s.sessionView(sess))
}

// Payments

type paymentView struct {
	store.Payment
	Timeline []store.Step `json:"timeline"`
}

func viewPayment(ctx context.Context, db store.DB, p store.Payment) (paymentView, error) {
	steps, err := store.Timeline(ctx, db, p.ID)
	return paymentView{Payment: p, Timeline: steps}, err
}

var errPaymentNotFound = newError(http.StatusNotFound, typeNotFound, "payment_not_found", "no such payment in this session")

// errStale answers a change that lost a race the row locks should have
// prevented: the payment moved on meanwhile.
var errStale = newError(http.StatusConflict, typeConflict, "invalid_status", "the payment changed meanwhile; read it again")

func (s *server) createPayment(ctx context.Context, tx pgx.Tx, sess store.Session, r *http.Request, body []byte) (int, any, error) {
	req, e := parseCreate(body)
	if e != nil {
		return 0, nil, e
	}
	p, err := store.CreatePayment(ctx, tx, sess.ID, req.Amount, req.Scenario, req.Description)
	if errors.Is(err, store.ErrPaymentLimit) {
		return 0, nil, newError(http.StatusForbidden, typeLimit, "session_payment_limit",
			"this session has made all "+strconv.Itoa(sess.MaxPayments)+" payments it may; open a new session")
	}
	if err != nil {
		return 0, nil, err
	}
	if req.Confirm {
		if p, err = s.confirm(ctx, tx, p); err != nil {
			return 0, nil, err
		}
	}
	v, err := viewPayment(ctx, tx, p)
	return http.StatusCreated, v, err
}

func (s *server) confirm(ctx context.Context, tx pgx.Tx, p store.Payment) (store.Payment, error) {
	if p.Status != payment.RequiresConfirmation {
		return p, newError(http.StatusConflict, typeConflict, "invalid_status",
			"only a payment in requires_confirmation can be confirmed; this one is "+string(p.Status))
	}
	p, err := s.store.Transition(ctx, tx, p.ID, payment.RequiresConfirmation, payment.Processing, "confirmed", "", nil)
	if errors.Is(err, store.ErrStaleStatus) {
		return p, errStale
	}
	if err == nil && s.Saga != nil {
		err = s.Saga.StartPayment(ctx, tx, p)
	}
	return p, err
}

func (s *server) confirmPayment(ctx context.Context, tx pgx.Tx, sess store.Session, r *http.Request, body []byte) (int, any, error) {
	if _, e := parseObject(body); e != nil {
		return 0, nil, e
	}
	p, err := store.LockPayment(ctx, tx, sess.ID, r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		return 0, nil, errPaymentNotFound
	}
	if err != nil {
		return 0, nil, err
	}
	if p, err = s.confirm(ctx, tx, p); err != nil {
		return 0, nil, err
	}
	v, err := viewPayment(ctx, tx, p)
	return http.StatusOK, v, err
}

func (s *server) refundPayment(ctx context.Context, tx pgx.Tx, sess store.Session, r *http.Request, body []byte) (int, any, error) {
	if _, e := parseObject(body); e != nil {
		return 0, nil, e
	}
	p, err := store.LockPayment(ctx, tx, sess.ID, r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		return 0, nil, errPaymentNotFound
	}
	if err != nil {
		return 0, nil, err
	}
	switch {
	case p.Status == payment.Refunded:
		return 0, nil, newError(http.StatusConflict, typeConflict, "already_refunded", "this payment has been refunded")
	case p.Status != payment.Succeeded:
		return 0, nil, newError(http.StatusConflict, typeConflict, "invalid_status",
			"only a succeeded payment can be refunded; this one is "+string(p.Status))
	case p.RefundRequestedAt != nil:
		return 0, nil, newError(http.StatusConflict, typeConflict, "refund_in_progress", "a refund of this payment is under way")
	}
	if p, err = store.RequestRefund(ctx, tx, p.ID); err != nil {
		if errors.Is(err, store.ErrStaleStatus) {
			err = errStale
		}
		return 0, nil, err
	}
	if s.Saga != nil {
		if err = s.Saga.StartRefund(ctx, tx, p); err != nil {
			return 0, nil, err
		}
	}
	v, err := viewPayment(ctx, tx, p)
	return http.StatusOK, v, err
}

func (s *server) getPayment(w http.ResponseWriter, r *http.Request) {
	p, err := s.store.Payment(r.Context(), sessionOf(r).ID, r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, errPaymentNotFound)
		return
	}
	if err != nil {
		s.internal(w, r, err)
		return
	}
	v, err := viewPayment(r.Context(), s.store.Pool(), p)
	if err != nil {
		s.internal(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, v)
}

// limitParam reads ?limit=, from 1 to max, def when absent.
func limitParam(r *http.Request, def, max int) (int, *Error) {
	v := r.URL.Query().Get("limit")
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 || n > max {
		return 0, paramError("invalid_param", "limit", "limit must be a number from 1 to "+strconv.Itoa(max))
	}
	return n, nil
}

type listView[T any] struct {
	Data []T `json:"data"`
}

// pageView is a page of a list; the next starts after the last item.
type pageView[T any] struct {
	Data    []T  `json:"data"`
	HasMore bool `json:"has_more"`
}

func (s *server) listPayments(w http.ResponseWriter, r *http.Request) {
	limit, e := limitParam(r, 20, 50)
	if e != nil {
		writeError(w, e)
		return
	}
	ps, more, err := s.store.PaymentsPage(r.Context(), sessionOf(r).ID, limit, r.URL.Query().Get("starting_after"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, paramError("invalid_param", "starting_after", "starting_after is not a payment of this session"))
		return
	}
	if err != nil {
		s.internal(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, pageView[store.Payment]{Data: ps, HasMore: more})
}

// Balance and events

type accountView struct {
	Account    string `json:"account"`
	Balance    int64  `json:"balance"`
	Available  int64  `json:"available"`
	PendingOut uint64 `json:"pending_out"`
	PendingIn  uint64 `json:"pending_in"`
}

func viewAccount(a ledger.Account) accountView {
	return accountView{Account: a.ID, Balance: ledger.Balance(a), Available: ledger.Available(a),
		PendingOut: a.DebitsPending, PendingIn: a.CreditsPending}
}

func (s *server) balance(w http.ResponseWriter, r *http.Request) {
	cust, merch, err := s.sandbox.Balances(r.Context(), sessionOf(r).ID)
	if err != nil {
		s.logger.Warn("balance", "err", err)
		writeError(w, errLedgerUnavailable)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"unit": payment.Unit, "customer": viewAccount(cust), "merchant": viewAccount(merch)})
}

func (s *server) listEvents(w http.ResponseWriter, r *http.Request) {
	limit, e := limitParam(r, 50, 100)
	if e != nil {
		writeError(w, e)
		return
	}
	events, err := s.store.Events(r.Context(), sessionOf(r).ID, r.URL.Query().Get("after"), limit)
	if err != nil {
		s.internal(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, listView[store.Event]{Data: events})
}
