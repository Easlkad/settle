// Package webhook sends every session's payment events, signed, to that
// session's webhook receiver, through relay; and it is that receiver.
//
// relay's tables live in settle's schema, so an event is published in the
// transaction that records it: the payment's change, the event, its
// delivery and the delivery's first job commit together or not at all.
// Every session has an endpoint of its own, so a visitor who breaks their
// receiver opens only their own circuit.
package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Easlkad/relay/delivery"
	rstore "github.com/Easlkad/relay/store"
	"github.com/Easlkad/settle/store"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Queue is the conveyor queue deliveries run on.
const Queue = "webhooks"

// ErrNotFound reports a delivery that is not the session's.
var ErrNotFound = errors.New("webhook: no such delivery")

// ErrNotDead reports a resend of a delivery that has not given up.
var ErrNotDead = errors.New("webhook: only a delivery that gave up can be resent")

// DefaultPolicy retries for about four minutes: long enough to fix a
// broken receiver and watch the event arrive, short enough to watch it give
// up.
var DefaultPolicy = delivery.Policy{
	Schedule: []time.Duration{2 * time.Second, 5 * time.Second, 10 * time.Second, 20 * time.Second,
		40 * time.Second, time.Minute, 2 * time.Minute},
	Jitter:  0.2,
	Timeout: 3 * time.Second,
}

// DefaultConfig is the public sandbox's: the policy above, a circuit that
// opens after five failures for 15 seconds up to two minutes, and two
// hours of history, twice a session's life.
var DefaultConfig = delivery.Config{
	Policy:      DefaultPolicy,
	Breaker:     rstore.Breaker{Threshold: 5, Cooldown: 15 * time.Second, MaxCooldown: 2 * time.Minute},
	Retention:   delivery.Retention{Events: 50_000, MaxAge: 2 * time.Hour},
	Concurrency: 16,
}

// Hub publishes events to the sessions' endpoints and manages them.
type Hub struct {
	engine   *delivery.Engine
	relay    *rstore.Store
	pool     *pgxpool.Pool
	receiver string
	// Platforms maps a platform's name to its receiver: a platform's
	// sessions deliver there, not to settle's own receiver.
	Platforms map[string]string
}

// Migrate creates relay's tables; conveyor's must exist already.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error { return rstore.Migrate(ctx, pool) }

// New returns a hub delivering to the receiver at receiverURL, with relay
// configured by cfg; its Queue defaults to Queue.
func New(pool *pgxpool.Pool, receiverURL string, cfg delivery.Config) (*Hub, error) {
	if cfg.Queue == "" {
		cfg.Queue = Queue
	}
	relay := rstore.New(pool)
	engine, err := delivery.New(pool, relay, cfg)
	if err != nil {
		return nil, err
	}
	return &Hub{engine: engine, relay: relay, pool: pool, receiver: receiverURL}, nil
}

// Run delivers until ctx ends.
func (h *Hub) Run(ctx context.Context) error { return h.engine.Run(ctx) }

// EndpointURL is where a session's events are delivered: settle's own
// receiver for a visitor's session, the platform's for a platform's, with
// the session's ID last.
func (h *Hub) EndpointURL(sess store.Session) (string, error) {
	if sess.Platform == "" {
		return h.receiver + "/hooks/" + sess.ID, nil
	}
	base, ok := h.Platforms[sess.Platform]
	if !ok {
		return "", fmt.Errorf("webhook: platform %q has no receiver", sess.Platform)
	}
	return base + "/" + sess.ID, nil
}

// SessionOf names the session an endpoint URL was made for, if any.
func (h *Hub) SessionOf(url string) (string, bool) {
	if id, ok := strings.CutPrefix(url, h.receiver+"/hooks/"); ok {
		return id, true
	}
	for _, base := range h.Platforms {
		if id, ok := strings.CutPrefix(url, base+"/"); ok {
			return id, true
		}
	}
	return "", false
}

// Open gives a session its endpoint, subscribed to every event type.
func (h *Hub) Open(ctx context.Context, sess store.Session) (int64, error) {
	url, err := h.EndpointURL(sess)
	if err != nil {
		return 0, err
	}
	ep, err := h.relay.CreateEndpoint(ctx, url, store.EventTypes)
	if err != nil {
		return 0, err
	}
	return ep.ID, nil
}

// Close removes an endpoint with its deliveries. One already gone is fine.
func (h *Hub) Close(ctx context.Context, endpointID int64) error {
	if err := h.relay.DeleteEndpoint(ctx, endpointID); err != nil && !errors.Is(err, rstore.ErrNotFound) {
		return err
	}
	return nil
}

// Publish is the store's outbox: it sends ev to its session's endpoint in
// the transaction that records it. The event's ID is relay's idempotency
// key, so it is published once however often this runs.
func (h *Hub) Publish(ctx context.Context, tx pgx.Tx, ev store.Event) error {
	var endpoint *int64
	if err := tx.QueryRow(ctx, `SELECT webhook_endpoint_id FROM settle_sessions WHERE id = $1`, ev.SessionID).Scan(&endpoint); err != nil {
		return err
	}
	if endpoint == nil {
		return nil
	}
	data, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	_, _, _, err = h.engine.PublishTx(ctx, tx, rstore.NewEvent{Type: ev.Type, Data: data, IdempotencyKey: ev.PublicID,
		Endpoints: []int64{*endpoint}})
	return err
}

// Endpoint is what a session sees of its endpoint.
type Endpoint struct {
	URL    string `json:"url"`
	Secret string `json:"secret"`
	// Circuit is closed, open or half_open; while it is open, deliveries
	// wait instead of spending attempts.
	Circuit             string     `json:"circuit"`
	CircuitOpenUntil    *time.Time `json:"circuit_open_until"`
	ConsecutiveFailures int        `json:"consecutive_failures"`
}

func (h *Hub) Endpoint(ctx context.Context, endpointID int64) (Endpoint, error) {
	ep, err := h.relay.Endpoint(ctx, endpointID)
	if err != nil {
		return Endpoint{}, err
	}
	return Endpoint{URL: ep.URL, Secret: ep.Secret, Circuit: ep.Circuit(time.Now()), CircuitOpenUntil: ep.CircuitOpenUntil,
		ConsecutiveFailures: ep.ConsecutiveFailures}, nil
}

// Attempt is one try at a delivery.
type Attempt struct {
	Attempt    int       `json:"attempt"`
	StartedAt  time.Time `json:"started_at"`
	DurationMS int64     `json:"duration_ms"`
	// Status is the receiver's answer, 0 if none came.
	Status  int    `json:"status"`
	Error   string `json:"error,omitempty"`
	Outcome string `json:"outcome"`
}

// Delivery is one event on its way to the session's receiver.
type Delivery struct {
	ID int64 `json:"id"`
	// WebhookID is the webhook-id header, the same on every attempt.
	WebhookID     string     `json:"webhook_id"`
	Type          string     `json:"type"`
	State         string     `json:"state"`
	NextAttemptAt *time.Time `json:"next_attempt_at"`
	LastError     *string    `json:"last_error"`
	CreatedAt     time.Time  `json:"created_at"`
	Attempts      []Attempt  `json:"attempts"`
}

// Deliveries lists an endpoint's latest deliveries, newest first, with
// their attempts.
func (h *Hub) Deliveries(ctx context.Context, endpointID int64, limit int) ([]Delivery, error) {
	rows, err := h.relay.ListDeliveries(ctx, rstore.DeliveryFilter{EndpointID: endpointID, Limit: limit})
	if err != nil {
		return nil, err
	}
	out := make([]Delivery, 0, len(rows))
	for _, r := range rows {
		as, err := h.relay.Attempts(ctx, r.ID)
		if err != nil {
			return nil, err
		}
		d := Delivery{ID: r.ID, WebhookID: r.EventPublicID, Type: r.EventType, State: r.State, NextAttemptAt: r.NextAttemptAt,
			LastError: r.LastError, CreatedAt: r.CreatedAt, Attempts: make([]Attempt, 0, len(as))}
		if d.State != rstore.StatePending {
			d.NextAttemptAt = nil
		}
		for _, a := range as {
			d.Attempts = append(d.Attempts, Attempt{Attempt: a.Attempt, StartedAt: a.StartedAt, DurationMS: a.Duration.Milliseconds(),
				Status: a.StatusCode, Error: a.Error, Outcome: a.Outcome})
		}
		out = append(out, d)
	}
	return out, nil
}

// Resend gives a delivery of the endpoint that gave up a fresh set of
// attempts.
func (h *Hub) Resend(ctx context.Context, endpointID, deliveryID int64) error {
	t, err := h.relay.Target(ctx, deliveryID)
	if errors.Is(err, rstore.ErrNotFound) || err == nil && t.Delivery.EndpointID != endpointID {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	_, err = h.engine.Resend(ctx, deliveryID)
	if errors.Is(err, rstore.ErrNotDead) {
		return ErrNotDead
	}
	return err
}

// Remove deletes an endpoint and reports whether it was there.
func (h *Hub) Remove(ctx context.Context, endpointID int64) (bool, error) {
	err := h.relay.DeleteEndpoint(ctx, endpointID)
	if errors.Is(err, rstore.ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// Endpoints lists every endpoint's ID and URL, for reconciliation.
func (h *Hub) Endpoints(ctx context.Context) (map[int64]string, error) {
	eps, err := h.relay.ListEndpoints(ctx)
	if err != nil {
		return nil, err
	}
	out := make(map[int64]string, len(eps))
	for _, ep := range eps {
		out[ep.ID] = ep.URL
	}
	return out, nil
}
