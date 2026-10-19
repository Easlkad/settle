// Package sandbox opens and closes visitor sessions. A session is an API key
// and two ledger accounts of its own, a customer funded with play money and
// a merchant. When it expires its accounts are swept back to the bank and
// purged from the ledger, and its rows are deleted.
package sandbox

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/Easlkad/settle/ledger"
	"github.com/Easlkad/settle/payment"
	"github.com/Easlkad/settle/store"
)

// KeyPrefix starts every API key.
const KeyPrefix = "settle_test_"

// Accounts shared by every session. The bank is where play money comes from
// and goes back to, so its balance may go negative.
const (
	BankAccount = "bank"
	FeeAccount  = "fees"
)

// CustomerAccount is the ledger account the session's customer pays from.
func CustomerAccount(sessionID string) string { return sessionID + ":customer" }

// MerchantAccount is the ledger account the session's merchant is paid to.
func MerchantAccount(sessionID string) string { return sessionID + ":merchant" }

// ErrLedger wraps a ledger call that failed or did not finish in time.
var ErrLedger = errors.New("sandbox: ledger call failed")

// NewKey returns a fresh API key.
func NewKey() string { return KeyPrefix + payment.RandomString(32) }

// HashKey is what the store keeps of an API key.
func HashKey(key string) []byte {
	h := sha256.Sum256([]byte(key))
	return h[:]
}

// ValidKey reports whether key looks like an API key, before any lookup.
func ValidKey(key string) bool {
	rest, ok := strings.CutPrefix(key, KeyPrefix)
	if !ok || len(rest) != 32 {
		return false
	}
	for _, c := range rest {
		if !('0' <= c && c <= '9' || 'A' <= c && c <= 'Z' || 'a' <= c && c <= 'z') {
			return false
		}
	}
	return true
}

type Config struct {
	TTL         time.Duration
	MaxSessions int
	MaxPayments int
	// Funds is what the customer starts with, in minor units.
	Funds int64
	// MerchantFunds is what the merchant starts with: refunds are paid
	// from its balance, and keep the fee.
	MerchantFunds int64
	// Grace is how long after expiry a session is closed, and how long an
	// unfinished one may stay opening.
	Grace time.Duration
	// LedgerTimeout bounds each ledger call.
	LedgerTimeout time.Duration
}

// DefaultConfig is the public sandbox's: one hour, 50 payments, 100
// sessions (what three small ledger nodes hold: about 4 KB a payment, and
// every open panel polls the leader), 10,000.00 credits for the customer and
// 1,000.00 for the merchant.
var DefaultConfig = Config{
	TTL: time.Hour, MaxSessions: 100, MaxPayments: 50, Funds: 10_000 * payment.MinorUnits,
	MerchantFunds: 1_000 * payment.MinorUnits, Grace: time.Minute, LedgerTimeout: 10 * time.Second,
}

// PlatformKeyPrefix starts every platform's key.
const PlatformKeyPrefix = "settle_platform_"

// ValidPlatformKey reports whether key looks like a platform's key.
func ValidPlatformKey(key string) bool {
	rest, ok := strings.CutPrefix(key, PlatformKeyPrefix)
	return ok && ValidKey(KeyPrefix+rest)
}

// Platform is a merchant known by configuration, such as rush, the sandbox
// ticket shop. Its key does not expire. It opens a session for each sale
// and acts on it with its key; the session's events go to WebhookURL.
type Platform struct {
	Name       string
	KeyHash    []byte
	WebhookURL string
}

// PlatformConfig is what a platform's sessions get. They are bigger than a
// visitor's, a sale's worth of payments from one pool customer, and fewer.
type PlatformConfig struct {
	TTL time.Duration
	// MaxSessions is how many sessions each platform may have at once.
	MaxSessions   int
	MaxPayments   int
	Funds         int64
	MerchantFunds int64
}

// DefaultPlatformConfig: an hour, two sessions at once (a sale and the one
// before it), 1,000 payments, 1,000,000.00 credits for the pool customer
// and 10,000.00 for the merchant, which pays refunds before it has sold.
var DefaultPlatformConfig = PlatformConfig{
	TTL: time.Hour, MaxSessions: 2, MaxPayments: 1000, Funds: 1_000_000 * payment.MinorUnits,
	MerchantFunds: 10_000 * payment.MinorUnits,
}

// Webhooks gives every session a webhook endpoint of its own.
type Webhooks interface {
	Open(ctx context.Context, sess store.Session) (endpointID int64, err error)
	Close(ctx context.Context, endpointID int64) error
}

type Manager struct {
	Config
	store  *store.Store
	ledger *ledger.Client
	logger *slog.Logger
	// Webhooks, if set, opens an endpoint for every session and closes it
	// with the session.
	Webhooks Webhooks
	// Platforms and the sessions they get.
	Platforms []Platform
	Platform  PlatformConfig
}

func New(st *store.Store, lc *ledger.Client, cfg Config, logger *slog.Logger) *Manager {
	return &Manager{Config: cfg, store: st, ledger: lc, logger: logger, Platform: DefaultPlatformConfig}
}

// PlatformByKey finds the platform a key belongs to.
func (m *Manager) PlatformByKey(key string) (Platform, bool) {
	h := HashKey(key)
	for _, p := range m.Platforms {
		if subtle.ConstantTimeCompare(p.KeyHash, h) == 1 {
			return p, true
		}
	}
	return Platform{}, false
}

func (m *Manager) Store() *store.Store    { return m.store }
func (m *Manager) Ledger() *ledger.Client { return m.ledger }

// Setup opens the shared accounts if they are not open yet.
func (m *Manager) Setup(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, m.LedgerTimeout)
	defer cancel()
	_, err := m.ledger.Write(ctx, ledger.NewAccount(BankAccount, 0),
		ledger.NewAccount(FeeAccount, ledger.DebitsMustNotExceedCredits))
	return err
}

// Open starts a session and returns it with its API key, which is not kept
// anywhere. If the ledger cannot be reached the session stays opening and
// is closed later.
func (m *Manager) Open(ctx context.Context) (store.Session, string, error) {
	key := NewKey()
	sess, err := m.store.CreateSession(ctx, store.NewSession{ID: "ses_" + payment.RandomString(20), KeyHash: HashKey(key), TTL: m.TTL,
		Funds: m.Funds, MerchantFunds: m.MerchantFunds, MaxPayments: m.MaxPayments}, m.MaxSessions)
	if err != nil {
		return store.Session{}, "", err
	}
	if sess, err = m.finishOpen(ctx, sess); err != nil {
		return store.Session{}, "", err
	}
	return sess, key, nil
}

// ErrSessionEnded reports a platform's reference whose session is closing
// or expired.
var ErrSessionEnded = errors.New("sandbox: the reference's session has ended")

// OpenPlatform opens the platform's session for reference, or returns the
// one it has, and reports whether it opened it. A session left opening by
// an earlier call that failed is finished, so the call can be repeated
// until it succeeds.
func (m *Manager) OpenPlatform(ctx context.Context, p Platform, reference string) (store.Session, bool, error) {
	cfg := m.Platform
	sess, created, err := m.store.CreatePlatformSession(ctx, store.NewSession{ID: "ses_" + payment.RandomString(20),
		Platform: p.Name, Reference: reference, TTL: cfg.TTL, Funds: cfg.Funds, MerchantFunds: cfg.MerchantFunds,
		MaxPayments: cfg.MaxPayments}, cfg.MaxSessions)
	switch {
	case err != nil:
		return store.Session{}, false, err
	case sess.State == store.SessionClosing || sess.State == store.SessionActive && !sess.Usable(time.Now()):
		return sess, false, ErrSessionEnded
	case sess.State == store.SessionOpening:
		sess, err = m.finishOpen(ctx, sess)
	}
	return sess, created, err
}

// finishOpen makes an opening session's ledger accounts and webhook
// endpoint and marks it active. Every step may be repeated: the ledger
// knows its accounts and transfers by ID, and of two endpoints made for a
// session the one recorded second is deleted.
func (m *Manager) finishOpen(ctx context.Context, sess store.Session) (store.Session, error) {
	lctx, cancel := context.WithTimeout(ctx, m.LedgerTimeout)
	defer cancel()
	cust, merch := CustomerAccount(sess.ID), MerchantAccount(sess.ID)
	events := []ledger.Event{
		ledger.NewAccount(cust, ledger.DebitsMustNotExceedCredits),
		ledger.NewAccount(merch, ledger.DebitsMustNotExceedCredits),
		ledger.NewTransfer(sess.ID+":fund", BankAccount, cust, uint64(sess.Funds), 0, "sandbox funds"),
	}
	if sess.MerchantFunds > 0 {
		events = append(events, ledger.NewTransfer(sess.ID+":fund_merchant", BankAccount, merch, uint64(sess.MerchantFunds), 0, "sandbox funds"))
	}
	if _, err := m.ledger.Write(lctx, events...); err != nil {
		return store.Session{}, fmt.Errorf("%w: open accounts: %w", ErrLedger, err)
	}
	if m.Webhooks != nil && sess.WebhookEndpointID == nil {
		// An endpoint made but not recorded is left to reconciliation.
		endpoint, err := m.Webhooks.Open(ctx, sess)
		if err != nil {
			return store.Session{}, fmt.Errorf("open webhook endpoint: %w", err)
		}
		ok, err := m.store.SetWebhookEndpoint(ctx, sess.ID, endpoint)
		if err != nil {
			return store.Session{}, err
		}
		if !ok {
			if err = m.Webhooks.Close(ctx, endpoint); err != nil {
				return store.Session{}, err
			}
		}
	}
	if err := m.store.ActivateSession(ctx, sess.ID); err != nil {
		return store.Session{}, err
	}
	return m.store.Session(ctx, sess.ID)
}

// Balances reads the session's accounts, linearizably.
func (m *Manager) Balances(ctx context.Context, sessionID string) (customer, merchant ledger.Account, err error) {
	ctx, cancel := context.WithTimeout(ctx, m.LedgerTimeout)
	defer cancel()
	accounts, err := m.ledger.Accounts(ctx, CustomerAccount(sessionID), MerchantAccount(sessionID))
	if err != nil {
		return customer, merchant, err
	}
	if len(accounts) != 2 {
		return customer, merchant, errors.New("sandbox: session accounts are missing from the ledger")
	}
	return accounts[0], accounts[1], nil
}

// Close closes a session if it may close: its ledger accounts are swept
// and purged, then its rows deleted. It reports whether it did.
func (m *Manager) Close(ctx context.Context, id string) (bool, error) {
	ok, err := m.store.BeginClose(ctx, id, m.Grace)
	if err != nil || !ok {
		return false, err
	}
	if err = m.Purge(ctx, id); err != nil {
		return false, err
	}
	if m.Webhooks != nil {
		sess, err := m.store.Session(ctx, id)
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return false, err
		}
		if err == nil && sess.WebhookEndpointID != nil {
			if err = m.Webhooks.Close(ctx, *sess.WebhookEndpointID); err != nil {
				return false, err
			}
		}
	}
	return true, m.store.DeleteSession(ctx, id)
}

// Purge moves every balance under the session's prefix back to the bank and
// removes its accounts and transfers, in one batch. Run again after an
// unknown outcome, it finds the accounts gone or still there, never half.
func (m *Manager) Purge(ctx context.Context, id string) error {
	ctx, cancel := context.WithTimeout(ctx, m.LedgerTimeout)
	defer cancel()
	prefix := id + ":"
	a, err := m.ledger.Query(ctx, ledger.Query{Kind: ledger.ListAccounts, Prefix: prefix, Limit: ledger.MaxBatch - 1})
	if err != nil || len(a.Accounts) == 0 {
		return err
	}
	var events []ledger.Event
	for _, acc := range a.Accounts {
		if acc.DebitsPending > 0 || acc.CreditsPending > 0 {
			return fmt.Errorf("sandbox: %s has pending amounts", acc.ID)
		}
		switch b := ledger.Balance(acc); {
		case b > 0:
			events = append(events, ledger.NewTransfer(acc.ID+":sweep", acc.ID, BankAccount, uint64(b), 0, "session closed"))
		case b < 0:
			events = append(events, ledger.NewTransfer(acc.ID+":sweep", BankAccount, acc.ID, uint64(-b), 0, "session closed"))
		}
	}
	_, err = m.ledger.Write(ctx, append(events, ledger.Purge(prefix))...)
	return err
}

// Sweep closes the sessions that may close and returns how many it closed.
func (m *Manager) Sweep(ctx context.Context) (int, error) {
	ids, err := m.store.ClosableSessions(ctx, m.Grace, 100)
	if err != nil {
		return 0, err
	}
	closed := 0
	var errs []error
	for _, id := range ids {
		ok, err := m.Close(ctx, id)
		if err != nil {
			errs = append(errs, fmt.Errorf("close %s: %w", id, err))
		}
		if ok {
			closed++
		}
	}
	return closed, errors.Join(errs...)
}

// Run sweeps every interval until ctx ends.
func (m *Manager) Run(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if n, err := m.Sweep(ctx); err != nil {
			m.logger.Warn("session sweep", "closed", n, "err", err)
		} else if n > 0 {
			m.logger.Info("session sweep", "closed", n)
		}
	}
}
