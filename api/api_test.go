package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Easlkad/settle/api"
	"github.com/Easlkad/settle/internal/ledgertest"
	"github.com/Easlkad/settle/internal/testdb"
	"github.com/Easlkad/settle/ledger"
	"github.com/Easlkad/settle/payment"
	"github.com/Easlkad/settle/sandbox"
	"github.com/Easlkad/settle/store"
	"github.com/Easlkad/throttle"
	"github.com/Easlkad/throttle/throttlehttp"
	"github.com/jackc/pgx/v5"
)

// fakeSaga records what the API starts. It can be made slow, or to fail the
// next calls, failing the transaction that confirmed the payment.
type fakeSaga struct {
	payments, refunds atomic.Int64
	delay             time.Duration
	fail              atomic.Int64
}

func (f *fakeSaga) StartPayment(ctx context.Context, tx pgx.Tx, p store.Payment) error {
	time.Sleep(f.delay)
	if f.fail.Add(-1) >= 0 {
		return errors.New("saga down")
	}
	f.payments.Add(1)
	return nil
}

func (f *fakeSaga) StartRefund(ctx context.Context, tx pgx.Tx, p store.Payment) error {
	f.refunds.Add(1)
	return nil
}

type env struct {
	t      *testing.T
	url    string
	sb     *sandbox.Manager
	st     *store.Store
	ledger *ledger.Client
	saga   *fakeSaga
}

func setup(t *testing.T, cfg sandbox.Config, saga *fakeSaga) *env {
	t.Helper()
	return setupWith(t, cfg, saga, api.Options{})
}

// prep, if given, readies the sandbox before the API serves it.
func setupWith(t *testing.T, cfg sandbox.Config, saga *fakeSaga, opts api.Options, prep ...func(*sandbox.Manager)) *env {
	t.Helper()
	pool := testdb.New(t, store.Migrate)
	c := ledgertest.Start(t, 3)
	lc := ledger.New(c.Nodes, ledgertest.Token, 4)
	st := store.New(pool)
	logger := slog.New(slog.DiscardHandler)
	sb := sandbox.New(st, lc, cfg, logger)
	for _, f := range prep {
		f(sb)
	}
	if err := sb.Setup(context.Background()); err != nil {
		t.Fatal(err)
	}
	var s api.Saga
	if saga != nil {
		s = saga
	}
	opts.Saga = s
	srv := httptest.NewServer(api.New(sb, logger, opts))
	t.Cleanup(srv.Close)
	return &env{t: t, url: srv.URL, sb: sb, st: st, ledger: lc, saga: saga}
}

func testConfig() sandbox.Config {
	cfg := sandbox.DefaultConfig
	cfg.LedgerTimeout = 5 * time.Second
	return cfg
}

type response struct {
	status int
	header http.Header
	body   []byte
}

func (r response) json(t *testing.T) map[string]any {
	t.Helper()
	var v map[string]any
	if err := json.Unmarshal(r.body, &v); err != nil {
		t.Fatalf("status %d, body %q: %v", r.status, r.body, err)
	}
	return v
}

// code returns the error code of an error response, or "".
func (r response) code() string {
	var v struct{ Error struct{ Code, Param string } }
	json.Unmarshal(r.body, &v)
	return v.Error.Code
}

func (e *env) do(method, path, key, idem, body string) response {
	e.t.Helper()
	req, err := http.NewRequest(method, e.url+path, strings.NewReader(body))
	if err != nil {
		e.t.Fatal(err)
	}
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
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

func (e *env) open() (key, id string) {
	e.t.Helper()
	r := e.do("POST", "/v1/sessions", "", "", "")
	if r.status != http.StatusCreated {
		e.t.Fatalf("open session: %d %s", r.status, r.body)
	}
	v := r.json(e.t)
	return v["api_key"].(string), v["id"].(string)
}

func (e *env) want(r response, status int, code string) {
	e.t.Helper()
	if r.status != status || r.code() != code {
		e.t.Fatalf("got %d %q, want %d %q: %s", r.status, r.code(), status, code, r.body)
	}
}

// finish moves a payment on as the saga will, from processing or succeeded.
func (e *env) finish(id string, from, to payment.Status) {
	e.t.Helper()
	err := e.st.Tx(context.Background(), func(tx pgx.Tx) error {
		_, err := e.st.Transition(context.Background(), tx, id, from, to, "test", "", nil)
		return err
	})
	if err != nil {
		e.t.Fatal(err)
	}
}

func steps(v map[string]any) []string {
	var out []string
	for _, s := range v["timeline"].([]any) {
		out = append(out, s.(map[string]any)["step"].(string))
	}
	return out
}

func TestPaymentLifecycle(t *testing.T) {
	e := setup(t, testConfig(), &fakeSaga{})
	key, id := e.open()
	if !strings.HasPrefix(key, sandbox.KeyPrefix) || !strings.HasPrefix(id, "ses_") {
		t.Fatalf("key %q, session %q", key, id)
	}
	sess := e.do("GET", "/v1/session", key, "", "").json(t)
	if sess["api_key"] != nil || sess["payments_limit"] != 50.0 || sess["notice"] != api.Notice {
		t.Fatalf("session: %v", sess)
	}
	bal := e.do("GET", "/v1/balance", key, "", "").json(t)
	if c := bal["customer"].(map[string]any); c["balance"] != 1_000_000.0 || c["available"] != 1_000_000.0 {
		t.Fatalf("balance: %v", bal)
	}

	r := e.do("POST", "/v1/payments", key, "", `{"amount":1500,"description":"tea"}`)
	if r.status != http.StatusCreated {
		t.Fatalf("create: %d %s", r.status, r.body)
	}
	p := r.json(t)
	pid := p["id"].(string)
	if p["status"] != "requires_confirmation" || p["scenario"] != "ok" || p["unit"] != "credit" || p["description"] != "tea" {
		t.Fatalf("created: %v", p)
	}
	if e.saga.payments.Load() != 0 {
		t.Fatal("saga started before confirmation")
	}
	e.want(e.do("POST", "/v1/payments/"+pid+"/refund", key, "", ""), http.StatusConflict, "invalid_status")

	p = e.do("POST", "/v1/payments/"+pid+"/confirm", key, "", "").json(t)
	if p["status"] != "processing" || e.saga.payments.Load() != 1 {
		t.Fatalf("confirmed: %v, saga %d", p, e.saga.payments.Load())
	}
	e.want(e.do("POST", "/v1/payments/"+pid+"/confirm", key, "", ""), http.StatusConflict, "invalid_status")

	e.finish(pid, payment.Processing, payment.Succeeded)
	p = e.do("POST", "/v1/payments/"+pid+"/refund", key, "", "{}").json(t)
	if p["status"] != "succeeded" || p["refund_requested_at"] == nil || e.saga.refunds.Load() != 1 {
		t.Fatalf("refund requested: %v", p)
	}
	e.want(e.do("POST", "/v1/payments/"+pid+"/refund", key, "", ""), http.StatusConflict, "refund_in_progress")
	e.finish(pid, payment.Succeeded, payment.Refunded)
	e.want(e.do("POST", "/v1/payments/"+pid+"/refund", key, "", ""), http.StatusConflict, "already_refunded")

	p = e.do("GET", "/v1/payments/"+pid, key, "", "").json(t)
	if got := strings.Join(steps(p), ","); got != "created,confirmed,test,refund_requested,test" || p["status"] != "refunded" {
		t.Fatalf("timeline %s, status %v", got, p["status"])
	}

	// confirm: true does both steps at once.
	p = e.do("POST", "/v1/payments", key, "", `{"amount":99,"scenario":"bank_timeout","confirm":true}`).json(t)
	if p["status"] != "processing" || strings.Join(steps(p), ",") != "created,confirmed" || e.saga.payments.Load() != 2 {
		t.Fatalf("create and confirm: %v", p)
	}
	e.finish(p["id"].(string), payment.Processing, payment.Failed)

	list := e.do("GET", "/v1/payments?limit=10", key, "", "").json(t)["data"].([]any)
	if len(list) != 2 || list[0].(map[string]any)["amount"] != 99.0 {
		t.Fatalf("list: %v", list)
	}
	// A page at a time, each starting after the last.
	newest := list[0].(map[string]any)["id"].(string)
	page := e.do("GET", "/v1/payments?limit=1", key, "", "").json(t)
	if data := page["data"].([]any); len(data) != 1 || data[0].(map[string]any)["id"] != newest || page["has_more"] != true {
		t.Fatalf("first page: %v", page)
	}
	page = e.do("GET", "/v1/payments?limit=1&starting_after="+newest, key, "", "").json(t)
	if data := page["data"].([]any); len(data) != 1 || data[0].(map[string]any)["id"] != pid || page["has_more"] != false {
		t.Fatalf("second page: %v", page)
	}
	if page = e.do("GET", "/v1/payments?starting_after="+pid, key, "", "").json(t); len(page["data"].([]any)) != 0 || page["has_more"] != false {
		t.Fatalf("after the last: %v", page)
	}
	e.want(e.do("GET", "/v1/payments?starting_after=pay_nope", key, "", ""), http.StatusBadRequest, "invalid_param")
	var types []string
	events := e.do("GET", "/v1/events", key, "", "").json(t)["data"].([]any)
	for _, ev := range events {
		types = append(types, ev.(map[string]any)["type"].(string))
	}
	if strings.Join(types, ",") != "payment.succeeded,payment.refunded,payment.failed" {
		t.Fatalf("events: %v", types)
	}
	first := events[0].(map[string]any)["id"].(string)
	if rest := e.do("GET", "/v1/events?after="+first, key, "", "").json(t)["data"].([]any); len(rest) != 2 {
		t.Fatalf("events after %s: %d", first, len(rest))
	}
	e.want(e.do("GET", "/v1/nope", key, "", ""), http.StatusNotFound, "route_not_found")
	e.want(e.do("DELETE", "/v1/payments", key, "", ""), http.StatusMethodNotAllowed, "method_not_allowed")
	e.want(e.do("GET", "/v1/payments?limit=500", key, "", ""), http.StatusBadRequest, "invalid_param")
}

func TestAuthentication(t *testing.T) {
	e := setup(t, testConfig(), nil)
	key, id := e.open()
	other, _ := e.open()
	e.want(e.do("GET", "/v1/balance", "", "", ""), http.StatusUnauthorized, "missing_api_key")
	e.want(e.do("GET", "/v1/balance", "sk_live_123", "", ""), http.StatusUnauthorized, "invalid_api_key")
	e.want(e.do("GET", "/v1/balance", sandbox.NewKey(), "", ""), http.StatusUnauthorized, "invalid_api_key")

	pid := e.do("POST", "/v1/payments", key, "", `{"amount":10}`).json(t)["id"].(string)
	e.want(e.do("GET", "/v1/payments/"+pid, other, "", ""), http.StatusNotFound, "payment_not_found")
	e.want(e.do("POST", "/v1/payments/"+pid+"/confirm", other, "", ""), http.StatusNotFound, "payment_not_found")
	if n := len(e.do("GET", "/v1/payments", other, "", "").json(t)["data"].([]any)); n != 0 {
		t.Fatalf("other session sees %d payments", n)
	}

	if _, err := e.st.Pool().Exec(context.Background(), `UPDATE settle_sessions SET expires_at = now() WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	e.want(e.do("GET", "/v1/balance", key, "", ""), http.StatusUnauthorized, "session_expired")
	e.want(e.do("POST", "/v1/payments", key, "k1", `{"amount":10}`), http.StatusUnauthorized, "session_expired")
}

func TestValidation(t *testing.T) {
	e := setup(t, testConfig(), nil)
	key, _ := e.open()
	for _, tc := range []struct {
		body, code, param string
	}{
		{`{"amount":1500,"description":"4242 4242 4242 4242"}`, "card_data_rejected", ""},
		{`{"amount":1500,"description":"4000-0566-5566-5556"}`, "card_data_rejected", ""},
		{`{"amount":1500,"card_number":"x"}`, "card_data_rejected", ""},
		{`{"amount":1500,"source":{"cvc":"123"}}`, "card_data_rejected", ""},
		{`{"amount":1500,"pan":"1"}`, "card_data_rejected", ""},
		{`{"amount":1500,"company":"acme"}`, "unknown_field", "company"},
		{``, "missing_param", "amount"},
		{`{"amount":null}`, "missing_param", "amount"},
		{`{"amount":15.5}`, "invalid_param", "amount"},
		{`{"amount":"1500"}`, "invalid_param", "amount"},
		{`{"amount":1e3}`, "invalid_param", "amount"},
		{`{"amount":0}`, "invalid_param", "amount"},
		{`{"amount":-5}`, "invalid_param", "amount"},
		{`{"amount":100000001}`, "invalid_param", "amount"},
		{`{"amount":10,"scenario":"stolen_card"}`, "invalid_param", "scenario"},
		{`{"amount":10,"scenario":3}`, "invalid_param", "scenario"},
		{`{"amount":10,"description":"` + strings.Repeat("x", 201) + `"}`, "invalid_param", "description"},
		{`{"amount":10,"description":"a\u0007b"}`, "invalid_param", "description"},
		{`{"amount":10,"confirm":"yes"}`, "invalid_param", "confirm"},
		{`[1,2]`, "invalid_json", ""},
		{`{"amount":10`, "invalid_json", ""},
	} {
		r := e.do("POST", "/v1/payments", key, "", tc.body)
		var v struct{ Error struct{ Code, Param string } }
		json.Unmarshal(r.body, &v)
		if r.status != http.StatusBadRequest || v.Error.Code != tc.code || v.Error.Param != tc.param {
			t.Errorf("%s: got %d %s %q", tc.body, r.status, r.body, v.Error.Param)
		}
		if strings.Contains(string(r.body), "4242") {
			t.Errorf("%s: response echoes card data", tc.body)
		}
	}
	e.want(e.do("POST", "/v1/payments", key, "", `{"amount":10,"description":"`+strings.Repeat("x", 17<<10)+`"}`),
		http.StatusRequestEntityTooLarge, "body_too_large")
	e.want(e.do("POST", "/v1/payments", key, "has space", `{"amount":10}`), http.StatusBadRequest, "invalid_idempotency_key")
	e.want(e.do("POST", "/v1/payments/x/confirm", key, "", `{"force":true}`), http.StatusBadRequest, "unknown_field")
	e.want(e.do("POST", "/v1/sessions", "", "", `{"card":"1"}`), http.StatusBadRequest, "card_data_rejected")

	// A refused card request is not kept under its key.
	e.want(e.do("POST", "/v1/payments", key, "card", `{"amount":10,"description":"4242424242424242"}`), http.StatusBadRequest, "card_data_rejected")
	e.want(e.do("POST", "/v1/payments", key, "card", `{"amount":10}`), http.StatusCreated, "")
	if n := len(e.do("GET", "/v1/payments", key, "", "").json(t)["data"].([]any)); n != 1 {
		t.Fatalf("%d payments, want 1", n)
	}
}

func TestIdempotency(t *testing.T) {
	e := setup(t, testConfig(), &fakeSaga{})
	key, _ := e.open()
	other, _ := e.open()
	count := func(k string) int {
		return len(e.do("GET", "/v1/payments?limit=50", k, "", "").json(t)["data"].([]any))
	}

	first := e.do("POST", "/v1/payments", key, "a", `{"amount":500}`)
	again := e.do("POST", "/v1/payments", key, "a", `{"amount":500}`)
	if first.status != http.StatusCreated || again.status != first.status || !bytes.Equal(first.body, again.body) {
		t.Fatalf("replay differs:\n%d %s\n%d %s", first.status, first.body, again.status, again.body)
	}
	if first.header.Get("Idempotent-Replayed") != "" || again.header.Get("Idempotent-Replayed") != "true" {
		t.Fatal("Idempotent-Replayed header is wrong")
	}
	e.want(e.do("POST", "/v1/payments", key, "a", `{"amount":501}`), http.StatusUnprocessableEntity, "idempotency_key_reused")
	pid := first.json(t)["id"].(string)
	e.want(e.do("POST", "/v1/payments/"+pid+"/confirm", key, "a", `{"amount":500}`), http.StatusUnprocessableEntity, "idempotency_key_reused")
	if count(key) != 1 {
		t.Fatalf("%d payments after replays", count(key))
	}

	// Keys belong to a session.
	e.want(e.do("POST", "/v1/payments", other, "a", `{"amount":500}`), http.StatusCreated, "")

	// Without a key, every request counts.
	e.do("POST", "/v1/payments", key, "", `{"amount":7}`)
	e.do("POST", "/v1/payments", key, "", `{"amount":7}`)
	if count(key) != 3 {
		t.Fatalf("%d payments, want 3", count(key))
	}

	// Error answers are kept too, state-dependent ones included.
	bad := e.do("POST", "/v1/payments", key, "b", `{"amount":0}`)
	e.want(bad, http.StatusBadRequest, "invalid_param")
	if r := e.do("POST", "/v1/payments", key, "b", `{"amount":0}`); !bytes.Equal(r.body, bad.body) || r.header.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("error not replayed: %s", r.body)
	}
	c1 := e.do("POST", "/v1/payments/"+pid+"/confirm", key, "c", "")
	e.want(e.do("POST", "/v1/payments/"+pid+"/confirm", key, "c2", ""), http.StatusConflict, "invalid_status")
	if r := e.do("POST", "/v1/payments/"+pid+"/confirm", key, "c", ""); r.status != http.StatusOK || !bytes.Equal(r.body, c1.body) {
		t.Fatalf("confirm replay: %d %s", r.status, r.body)
	}
	if e.saga.payments.Load() != 1 {
		t.Fatalf("saga started %d times", e.saga.payments.Load())
	}

	// A failure on our side keeps nothing: the retry runs and the first
	// attempt left no payment behind.
	e.saga.fail.Store(1)
	e.want(e.do("POST", "/v1/payments", key, "d", `{"amount":42,"confirm":true}`), http.StatusInternalServerError, "internal_error")
	r := e.do("POST", "/v1/payments", key, "d", `{"amount":42,"confirm":true}`)
	if r.status != http.StatusCreated || r.header.Get("Idempotent-Replayed") != "" || r.json(t)["status"] != "processing" {
		t.Fatalf("retry after failure: %d %s", r.status, r.body)
	}
	if count(key) != 4 || e.saga.payments.Load() != 2 {
		t.Fatalf("%d payments, saga %d", count(key), e.saga.payments.Load())
	}
}

// Requests repeating a key while the first is still running wait for it and
// get its answer; the work happens once.
func TestConcurrentSameKey(t *testing.T) {
	e := setup(t, testConfig(), &fakeSaga{delay: 300 * time.Millisecond})
	key, _ := e.open()
	const n = 10
	res := make([]response, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { res[i] = e.do("POST", "/v1/payments", key, "same", `{"amount":300,"confirm":true}`) })
	}
	wg.Wait()
	replayed := 0
	for _, r := range res {
		if r.status != http.StatusCreated || !bytes.Equal(r.body, res[0].body) {
			t.Fatalf("%d %s vs %s", r.status, r.body, res[0].body)
		}
		if r.header.Get("Idempotent-Replayed") == "true" {
			replayed++
		}
	}
	if replayed != n-1 || e.saga.payments.Load() != 1 {
		t.Fatalf("%d replayed, saga started %d times", replayed, e.saga.payments.Load())
	}
}

// A request whose twin holds the key for longer than the wait gets 409, and
// may retry later to get the answer.
func TestConcurrentSameKeyTimesOut(t *testing.T) {
	e := setup(t, testConfig(), &fakeSaga{delay: 1500 * time.Millisecond})
	e.st.IdempotencyWait = 300 * time.Millisecond
	key, _ := e.open()
	first := make(chan response)
	go func() { first <- e.do("POST", "/v1/payments", key, "slow", `{"amount":300,"confirm":true}`) }()
	time.Sleep(200 * time.Millisecond)
	e.want(e.do("POST", "/v1/payments", key, "slow", `{"amount":300,"confirm":true}`), http.StatusConflict, "idempotency_in_progress")
	r := <-first
	if r.status != http.StatusCreated {
		t.Fatalf("first: %d %s", r.status, r.body)
	}
	if again := e.do("POST", "/v1/payments", key, "slow", `{"amount":300,"confirm":true}`); !bytes.Equal(again.body, r.body) {
		t.Fatalf("later retry: %s", again.body)
	}
}

// Many confirmations of one payment, under different keys or none: one
// wins, the others see it is no longer awaiting confirmation.
func TestConcurrentConfirm(t *testing.T) {
	e := setup(t, testConfig(), &fakeSaga{})
	key, _ := e.open()
	pid := e.do("POST", "/v1/payments", key, "", `{"amount":300}`).json(t)["id"].(string)
	const n = 10
	var ok, conflict atomic.Int64
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			idem := ""
			if i%2 == 0 {
				idem = "k" + string(rune('a'+i))
			}
			switch r := e.do("POST", "/v1/payments/"+pid+"/confirm", key, idem, ""); {
			case r.status == http.StatusOK:
				ok.Add(1)
			case r.code() == "invalid_status":
				conflict.Add(1)
			default:
				t.Errorf("%d %s", r.status, r.body)
			}
		})
	}
	wg.Wait()
	if ok.Load() != 1 || conflict.Load() != n-1 || e.saga.payments.Load() != 1 {
		t.Fatalf("ok %d, conflict %d, saga %d", ok.Load(), conflict.Load(), e.saga.payments.Load())
	}
}

func TestLimits(t *testing.T) {
	cfg := testConfig()
	cfg.MaxPayments, cfg.MaxSessions = 5, 3
	e := setup(t, cfg, nil)
	key, _ := e.open()
	var created atomic.Int64
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			switch r := e.do("POST", "/v1/payments", key, "", `{"amount":1}`); {
			case r.status == http.StatusCreated:
				created.Add(1)
			case r.code() != "session_payment_limit" || r.status != http.StatusForbidden:
				t.Errorf("%d %s", r.status, r.body)
			}
		})
	}
	wg.Wait()
	if created.Load() != 5 {
		t.Fatalf("%d payments created, limit 5", created.Load())
	}
	e.open()
	e.open()
	e.want(e.do("POST", "/v1/sessions", "", "", ""), http.StatusServiceUnavailable, "sandbox_full")
}

// Expired sessions are swept from the ledger and deleted, except while a
// payment is in flight. The ledger keeps balancing throughout.
func TestSessionsClose(t *testing.T) {
	cfg := testConfig()
	cfg.Grace = 0
	e := setup(t, cfg, nil)
	ctx := context.Background()
	idle, idleID := e.open()
	busy, busyID := e.open()
	e.do("POST", "/v1/payments", idle, "", `{"amount":10}`)
	pid := e.do("POST", "/v1/payments", busy, "", `{"amount":10,"confirm":true}`).json(t)["id"].(string)
	// A session whose ledger accounts were never made.
	if _, err := e.st.CreateSession(ctx, store.NewSession{ID: "ses_stuck", KeyHash: sandbox.HashKey(sandbox.NewKey()), TTL: time.Hour,
		Funds: 1, MaxPayments: 1}, 10); err != nil {
		t.Fatal(err)
	}
	if _, err := e.st.Pool().Exec(ctx, `UPDATE settle_sessions SET expires_at = now() - interval '1 second',
		created_at = now() - interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	if n, err := e.sb.Sweep(ctx); err != nil || n != 2 {
		t.Fatalf("closed %d: %v", n, err)
	}
	if _, err := e.st.Session(ctx, idleID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("idle session still there: %v", err)
	}
	accounts := func(id string) int {
		a, err := e.ledger.Query(ctx, ledger.Query{Kind: ledger.ListAccounts, Prefix: id + ":", Limit: 10})
		if err != nil {
			t.Fatal(err)
		}
		return len(a.Accounts)
	}
	if accounts(idleID) != 0 || accounts(busyID) != 2 {
		t.Fatal("wrong accounts purged")
	}

	e.finish(pid, payment.Processing, payment.Failed)
	if n, err := e.sb.Sweep(ctx); err != nil || n != 1 {
		t.Fatalf("closed %d: %v", n, err)
	}
	if accounts(busyID) != 0 {
		t.Fatal("busy session's accounts left")
	}
	sums, err := e.ledger.Sums(ctx)
	if err != nil {
		t.Fatal(err)
	}
	bank, err := e.ledger.Accounts(ctx, sandbox.BankAccount)
	if err != nil {
		t.Fatal(err)
	}
	if sums.Accounts != 2 || sums.DebitsPosted != sums.CreditsPosted || ledger.Balance(bank[0]) != 0 {
		t.Fatalf("ledger after sweep: %+v, bank %+v", sums, bank[0])
	}
}

func TestSessionRateLimit(t *testing.T) {
	limit := throttle.NewMemory(throttle.TokenBucket{Capacity: 2, Rate: throttle.Rate{N: 2, Per: time.Minute}})
	e := setupWith(t, testConfig(), nil, api.Options{SessionLimit: limit,
		ClientKey: throttlehttp.ClientIP("X-Real-IP", netip.MustParsePrefix("127.0.0.0/8"))})
	open := func(ip string) response {
		req, _ := http.NewRequest("POST", e.url+"/v1/sessions", nil)
		req.Header.Set("X-Real-IP", ip)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		return response{res.StatusCode, res.Header, b}
	}
	for _, ip := range []string{"192.0.2.1", "192.0.2.1", "192.0.2.2"} {
		e.want(open(ip), http.StatusCreated, "")
	}
	r := open("192.0.2.1")
	e.want(r, http.StatusTooManyRequests, "session_rate_limited")
	if r.header.Get("Retry-After") != "30" || r.header.Get("RateLimit-Limit") != "2" {
		t.Errorf("429 headers: %v", r.header)
	}
	var n int
	if err := e.st.Pool().QueryRow(context.Background(), "SELECT count(*) FROM settle_sessions").Scan(&n); err != nil || n != 3 {
		t.Errorf("%d sessions (%v), want 3: a refused request opens none", n, err)
	}
	// Another address still has its own allowance, and the limit is only on
	// opening: the refused address's sessions keep working.
	e.want(open("192.0.2.2"), http.StatusCreated, "")
	key := open("192.0.2.3").json(t)["api_key"].(string)
	e.want(e.do("GET", "/v1/session", key, "", ""), http.StatusOK, "")
}
