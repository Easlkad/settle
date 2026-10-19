package api

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/Easlkad/settle/reconcile"
	"github.com/Easlkad/settle/store"
	"github.com/Easlkad/settle/webhook"
	"github.com/jackc/pgx/v5"
)

// Webhooks

type webhooksView struct {
	Endpoint webhook.Endpoint `json:"endpoint"`
	// Mode is how the receiver answers: ok, fail or hang.
	Mode       string             `json:"receiver_mode"`
	Deliveries []webhook.Delivery `json:"deliveries"`
	Received   []webhook.Receipt  `json:"received"`
}

var errNoEndpoint = newError(http.StatusNotFound, typeNotFound, "webhook_endpoint_not_found", "this session has no webhook endpoint")

func (s *server) webhooks(w http.ResponseWriter, r *http.Request) {
	limit, e := limitParam(r, 20, 50)
	if e != nil {
		writeError(w, e)
		return
	}
	sess := sessionOf(r)
	if sess.WebhookEndpointID == nil {
		writeError(w, errNoEndpoint)
		return
	}
	ctx := r.Context()
	var v webhooksView
	var err error
	if v.Endpoint, err = s.Webhooks.Endpoint(ctx, *sess.WebhookEndpointID); err != nil {
		s.internal(w, r, err)
		return
	}
	v.Mode = sess.WebhookMode
	if v.Deliveries, err = s.Webhooks.Deliveries(ctx, *sess.WebhookEndpointID, limit); err != nil {
		s.internal(w, r, err)
		return
	}
	if v.Received, err = webhook.Inbox(ctx, s.store.Pool(), sess.ID, limit); err != nil {
		s.internal(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, v)
}

var receiverModes = []string{store.WebhookOK, store.WebhookFail, store.WebhookHang}

func (s *server) setReceiver(ctx context.Context, tx pgx.Tx, sess store.Session, r *http.Request, body []byte) (int, any, error) {
	fields, e := parseObject(body, "mode")
	if e != nil {
		return 0, nil, e
	}
	if sess.Platform != "" {
		return 0, nil, newError(http.StatusConflict, typeConflict, "receiver_not_hosted",
			"this session's webhooks go to its platform's own receiver, not settle's")
	}
	var mode string
	if raw := fields["mode"]; isNull(raw) || json.Unmarshal(raw, &mode) != nil || !slices.Contains(receiverModes, mode) {
		return 0, nil, paramError("invalid_param", "mode", "mode must be ok (answer 200), fail (answer 500) or hang (process, never answer)")
	}
	if err := store.SetWebhookMode(ctx, tx, sess.ID, mode); err != nil {
		return 0, nil, err
	}
	return http.StatusOK, map[string]string{"receiver_mode": mode}, nil
}

func (s *server) resend(ctx context.Context, tx pgx.Tx, sess store.Session, r *http.Request, body []byte) (int, any, error) {
	if _, e := parseObject(body); e != nil {
		return 0, nil, e
	}
	notFound := newError(http.StatusNotFound, typeNotFound, "delivery_not_found", "no such webhook delivery in this session")
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || sess.WebhookEndpointID == nil {
		return 0, nil, notFound
	}
	switch err = s.Webhooks.Resend(ctx, *sess.WebhookEndpointID, id); {
	case errors.Is(err, webhook.ErrNotFound):
		return 0, nil, notFound
	case errors.Is(err, webhook.ErrNotDead):
		return 0, nil, newError(http.StatusConflict, typeConflict, "delivery_not_dead", "only a delivery that gave up can be resent")
	case err != nil:
		return 0, nil, err
	}
	return http.StatusOK, map[string]any{"id": id, "resent": true}, nil
}

// Reconciliation

type reconciliationView struct {
	reconcile.Report
	// Findings of other sessions are counted, not shown.
	OtherFindings int `json:"other_sessions_findings"`
}

// viewReport shows a session the findings about it and about the books as
// a whole.
func viewReport(rep reconcile.Report, sessionID string) reconciliationView {
	v := reconciliationView{Report: rep}
	v.Findings = []reconcile.Finding{}
	for _, f := range rep.Findings {
		if f.Session == "" || f.Session == sessionID {
			v.Findings = append(v.Findings, f)
		} else {
			v.OtherFindings++
		}
	}
	return v
}

func (s *server) reconciliation(w http.ResponseWriter, r *http.Request) {
	rep, err := s.Reconciler.Latest(r.Context())
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, newError(http.StatusNotFound, typeNotFound, "no_reconciliation", "no reconciliation has run yet"))
		return
	}
	if err != nil {
		s.internal(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, viewReport(rep, sessionOf(r).ID))
}

// reconcile runs a reconciliation now, unless one finished less than the
// cooldown ago. It runs outside any request transaction: it may take a
// while, and it changes nothing a retried request could repeat wrongly.
func (s *server) reconcile(w http.ResponseWriter, r *http.Request) {
	last, err := s.Reconciler.Latest(r.Context())
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		s.internal(w, r, err)
		return
	}
	if wait := last.FinishedAt.Add(s.ReconcileCooldown).Sub(s.now()); err == nil && wait > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(wait.Seconds()))))
		writeError(w, newError(http.StatusTooManyRequests, typeLimit, "reconciliation_cooldown",
			"a reconciliation ran moments ago; read it, or ask again in "+wait.Round(time.Second).String()))
		return
	}
	rep, err := s.Reconciler.Run(r.Context(), reconcile.TriggerManual)
	if errors.Is(err, reconcile.ErrBusy) {
		writeError(w, newError(http.StatusConflict, typeConflict, "reconciliation_running", "a reconciliation is running; read it when it ends"))
		return
	}
	if err != nil {
		s.internal(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, viewReport(rep, sessionOf(r).ID))
}
