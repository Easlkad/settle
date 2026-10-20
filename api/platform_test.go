package api_test

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/Easlkad/settle/api"
	"github.com/Easlkad/settle/ledger"
	"github.com/Easlkad/settle/payment"
	"github.com/Easlkad/settle/sandbox"
	"github.com/Easlkad/settle/store"
)

func platformKey() string { return sandbox.PlatformKeyPrefix + payment.RandomString(32) }

// pdo is do with a Settle-Session header.
func (e *env) pdo(method, path, key, session, idem, body string) response {
	e.t.Helper()
	req, err := http.NewRequest(method, e.url+path, strings.NewReader(body))
	if err != nil {
		e.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+key)
	if session != "" {
		req.Header.Set(api.SessionHeader, session)
	}
	if idem != "" {
		req.Header.Set("Idempotency-Key", idem)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		e.t.Fatal(err)
	}
	return response{res.StatusCode, res.Header, b}
}

// A platform opens a session per reference, again and again if it likes,
// outside the visitors' limits but within its own, and acts on its own
// sessions only.
func TestPlatformSessions(t *testing.T) {
	cfg := testConfig()
	cfg.MaxSessions = 1
	rush, other := platformKey(), platformKey()
	e := setupWith(t, cfg, &fakeSaga{}, api.Options{}, func(sb *sandbox.Manager) {
		sb.Platforms = []sandbox.Platform{{Name: "rush", KeyHash: sandbox.HashKey(rush)}, {Name: "other", KeyHash: sandbox.HashKey(other)}}
	})
	ctx := context.Background()
	open := func(key, ref string) response {
		return e.pdo("POST", "/v1/platform/sessions", key, "", "", `{"reference":"`+ref+`"}`)
	}

	visitor, visitorID := e.open()
	e.want(open(visitor, "sale-1"), http.StatusUnauthorized, "invalid_platform_key")
	e.want(open(platformKey(), "sale-1"), http.StatusUnauthorized, "invalid_platform_key")
	e.want(e.pdo("POST", "/v1/platform/sessions", rush, "", "", `{}`), http.StatusBadRequest, "missing_param")
	e.want(open(rush, "sale 1"), http.StatusBadRequest, "invalid_param")
	e.want(open(rush, strings.Repeat("x", 65)), http.StatusBadRequest, "invalid_param")

	r := open(rush, "sale-1")
	e.want(r, http.StatusCreated, "")
	s1 := r.json(t)
	id := s1["id"].(string)
	if s1["platform"] != "rush" || s1["reference"] != "sale-1" || s1["payments_limit"] != 1000.0 || s1["api_key"] != nil ||
		s1["starting_funds"] != float64(sandbox.DefaultPlatformConfig.Funds) || s1["webhook_receiver_mode"] != nil {
		t.Fatalf("platform session: %v", s1)
	}
	if again := open(rush, "sale-1"); again.status != http.StatusOK || again.json(t)["id"] != id {
		t.Fatalf("open again: %d %s", again.status, again.body)
	}
	// Concurrent opens of one reference make one session.
	var wg sync.WaitGroup
	ids := make([]string, 10)
	created := 0
	var mu sync.Mutex
	for i := range ids {
		wg.Go(func() {
			r := open(rush, "sale-2")
			if r.status != http.StatusCreated && r.status != http.StatusOK {
				t.Errorf("open: %d %s", r.status, r.body)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			ids[i] = r.json(t)["id"].(string)
			if r.status == http.StatusCreated {
				created++
			}
		})
	}
	wg.Wait()
	if created != 1 || ids[0] == id || strings.Count(strings.Join(ids, ","), ids[0]) != len(ids) {
		t.Fatalf("concurrent opens: %d created, ids %v", created, ids)
	}
	// Two at once per platform; the other platform and visitors have their
	// own counts.
	e.want(open(rush, "sale-3"), http.StatusServiceUnavailable, "platform_sessions_full")
	e.want(open(other, "sale-1"), http.StatusCreated, "")
	e.want(e.do("POST", "/v1/sessions", "", "", ""), http.StatusServiceUnavailable, "sandbox_full")

	// A platform key needs a session of its own; a visitor's key takes none.
	e.want(e.pdo("POST", "/v1/payments", rush, "", "", `{"amount":10}`), http.StatusBadRequest, "missing_session_header")
	e.want(e.pdo("GET", "/v1/session", rush, visitorID, "", ""), http.StatusNotFound, "session_not_found")
	e.want(e.pdo("GET", "/v1/session", other, id, "", ""), http.StatusNotFound, "session_not_found")
	e.want(e.pdo("GET", "/v1/session", rush, "ses_nope", "", ""), http.StatusNotFound, "session_not_found")
	e.want(e.pdo("GET", "/v1/session", visitor, id, "", ""), http.StatusBadRequest, "session_header_not_allowed")
	e.want(e.pdo("GET", "/v1/session", platformKey(), id, "", ""), http.StatusUnauthorized, "invalid_api_key")

	p := e.pdo("POST", "/v1/payments", rush, id, "order-1", `{"amount":2500,"confirm":true}`)
	e.want(p, http.StatusCreated, "")
	replay := e.pdo("POST", "/v1/payments", rush, id, "order-1", `{"amount":2500,"confirm":true}`)
	if replay.header.Get("Idempotent-Replayed") != "true" || replay.json(t)["id"] != p.json(t)["id"] || e.saga.payments.Load() != 1 {
		t.Fatalf("replay: %d %s", replay.status, replay.body)
	}
	// Idempotency keys are the session's: the same key in the platform's
	// other session is another request.
	if r := e.pdo("POST", "/v1/payments", rush, ids[0], "order-1", `{"amount":2500}`); r.status != http.StatusCreated ||
		r.header.Get("Idempotent-Replayed") != "" {
		t.Fatalf("other session, same key: %d %s", r.status, r.body)
	}
	bal := e.pdo("GET", "/v1/balance", rush, id, "", "").json(t)
	if c := bal["customer"].(map[string]any); c["balance"] != float64(sandbox.DefaultPlatformConfig.Funds) || c["pending_out"] != 0.0 {
		t.Fatalf("balance: %v", bal)
	}
	if r := e.pdo("GET", "/v1/payments", rush, id, "", ""); len(r.json(t)["data"].([]any)) != 1 {
		t.Fatalf("payments: %s", r.body)
	}
	e.want(e.pdo("POST", "/v1/payments", rush, id, "", `{"amount":0}`), http.StatusBadRequest, "invalid_param")

	// An ended session stays ended for its reference.
	if _, err := e.st.Pool().Exec(ctx, `UPDATE settle_sessions SET expires_at = now() WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	e.want(open(rush, "sale-1"), http.StatusConflict, "session_ended")
	e.want(e.pdo("GET", "/v1/session", rush, id, "", ""), http.StatusUnauthorized, "session_expired")
}

// A session left opening, its ledger accounts never made, is finished by
// the next open of its reference; one that expired is closed by the sweep
// like a visitor's, and its reference may then open a new one.
func TestPlatformSessionRecovers(t *testing.T) {
	cfg := testConfig()
	cfg.Grace = 0
	key := platformKey()
	e := setupWith(t, cfg, nil, api.Options{}, func(sb *sandbox.Manager) {
		sb.Platforms = []sandbox.Platform{{Name: "rush", KeyHash: sandbox.HashKey(key)}}
	})
	ctx := context.Background()
	pc := sandbox.DefaultPlatformConfig
	stuck, created, err := e.st.CreatePlatformSession(ctx, store.NewSession{ID: "ses_stuckplatform00000", Platform: "rush",
		Reference: "sale-1", TTL: pc.TTL, Funds: pc.Funds, MerchantFunds: pc.MerchantFunds, MaxPayments: pc.MaxPayments}, pc.MaxSessions)
	if err != nil || !created || stuck.State != store.SessionOpening {
		t.Fatalf("%+v %v %v", stuck, created, err)
	}
	r := e.pdo("POST", "/v1/platform/sessions", key, "", "", `{"reference":"sale-1"}`)
	if r.status != http.StatusOK || r.json(t)["id"] != stuck.ID {
		t.Fatalf("finish opening: %d %s", r.status, r.body)
	}
	accounts, err := e.ledger.Accounts(ctx, sandbox.CustomerAccount(stuck.ID), sandbox.MerchantAccount(stuck.ID))
	if err != nil || len(accounts) != 2 || ledger.Balance(accounts[0]) != pc.Funds || ledger.Balance(accounts[1]) != pc.MerchantFunds {
		t.Fatalf("accounts: %+v %v", accounts, err)
	}
	e.want(e.pdo("GET", "/v1/session", key, stuck.ID, "", ""), http.StatusOK, "")

	if _, err = e.st.Pool().Exec(ctx, `UPDATE settle_sessions SET expires_at = now() - interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	if n, err := e.sb.Sweep(ctx); err != nil || n != 1 {
		t.Fatalf("closed %d: %v", n, err)
	}
	if a, err := e.ledger.ListAccounts(ctx, stuck.ID+":"); err != nil || len(a) != 0 {
		t.Fatalf("accounts left: %v %v", a, err)
	}
	r = e.pdo("POST", "/v1/platform/sessions", key, "", "", `{"reference":"sale-1"}`)
	if r.status != http.StatusCreated || r.json(t)["id"] == stuck.ID {
		t.Fatalf("reopen: %d %s", r.status, r.body)
	}
}

// A platform ends a session when it is done with it: the session takes no
// more requests, the sweep closes it as an expired one, and its limit is
// free again at once.
func TestPlatformSessionEnds(t *testing.T) {
	cfg := testConfig()
	cfg.Grace = 0
	key := platformKey()
	e := setupWith(t, cfg, &fakeSaga{}, api.Options{}, func(sb *sandbox.Manager) {
		sb.Platforms = []sandbox.Platform{{Name: "rush", KeyHash: sandbox.HashKey(key)}}
		sb.Platform.MaxSessions = 1
	})
	ctx := context.Background()
	r := e.pdo("POST", "/v1/platform/sessions", key, "", "", `{"reference":"sale-1"}`)
	if r.status != http.StatusCreated {
		t.Fatalf("open: %d %s", r.status, r.body)
	}
	id := r.json(t)["id"].(string)
	e.want(e.pdo("POST", "/v1/platform/sessions", key, "", "", `{"reference":"sale-2"}`), http.StatusServiceUnavailable, "platform_sessions_full")

	r = e.pdo("POST", "/v1/session/end", key, id, "", "")
	if r.status != http.StatusOK || r.json(t)["id"] != id {
		t.Fatalf("end: %d %s", r.status, r.body)
	}
	e.want(e.pdo("GET", "/v1/session", key, id, "", ""), http.StatusUnauthorized, "session_expired")
	e.want(e.pdo("POST", "/v1/session/end", key, id, "", ""), http.StatusUnauthorized, "session_expired")
	e.want(e.pdo("POST", "/v1/platform/sessions", key, "", "", `{"reference":"sale-1"}`), http.StatusConflict, "session_ended")
	if n, err := e.sb.Sweep(ctx); err != nil || n != 1 {
		t.Fatalf("closed %d: %v", n, err)
	}
	e.want(e.pdo("POST", "/v1/session/end", key, id, "", ""), http.StatusNotFound, "session_not_found")
	if r = e.pdo("POST", "/v1/platform/sessions", key, "", "", `{"reference":"sale-2"}`); r.status != http.StatusCreated {
		t.Fatalf("open after the end: %d %s", r.status, r.body)
	}
}
