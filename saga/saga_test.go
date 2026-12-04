package saga_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Easlkad/conveyor"

	"github.com/Easlkad/relay/delivery"
	rstore "github.com/Easlkad/relay/store"
	"github.com/Easlkad/settle/api"
	"github.com/Easlkad/settle/bank"
	"github.com/Easlkad/settle/internal/ledgertest"
	"github.com/Easlkad/settle/internal/testdb"
	"github.com/Easlkad/settle/ledger"
	"github.com/Easlkad/settle/payment"
	"github.com/Easlkad/settle/reconcile"
	"github.com/Easlkad/settle/saga"
	"github.com/Easlkad/settle/sandbox"
	"github.com/Easlkad/settle/store"
	"github.com/Easlkad/settle/webhook"
	"github.com/jackc/pgx/v5/pgxpool"
)

func migrate(ctx context.Context, pool *pgxpool.Pool) error {
	if err := store.Migrate(ctx, pool); err != nil {
		return err
	}
	if err := conveyor.Migrate(ctx, pool); err != nil {
		return err
	}
	return webhook.Migrate(ctx, pool)
}

// crasher fails a payment's step at a point, once. errFreeze makes the step
// hang there, deaf to its context, as in a process that died: only the
// lease running out frees the step for another worker.
type crasher struct {
	mu     sync.Mutex
	points map[[2]string]error
	frozen atomic.Int64
	thaw   chan struct{}
}

func (c *crasher) at(point, payment string) error {
	c.mu.Lock()
	key := [2]string{payment, point}
	err, ok := c.points[key]
	if ok {
		delete(c.points, key)
	}
	c.mu.Unlock()
	if err == errFreeze {
		c.frozen.Add(1)
		<-c.thaw
		return errCrash
	}
	return err
}

func (c *crasher) set(payment, point string, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.points[[2]string{payment, point}] = err
}

// pending reports whether a crash set for a payment has not happened.
func (c *crasher) pending(payment string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for key := range c.points {
		if key[0] == payment {
			out = append(out, key[1])
		}
	}
	return out
}

var (
	errCrash  = errors.New("simulated crash")
	errFreeze = errors.New("simulated freeze")
)

type env struct {
	t       *testing.T
	cfg     sandbox.Config
	pool    *pgxpool.Pool
	st      *store.Store
	sb      *sandbox.Manager
	lc      *ledger.Client
	cluster *ledgertest.Cluster
	enqueue *conveyor.Client
	sg      *saga.Saga
	hub     *webhook.Hub
	rec     *reconcile.Reconciler
	crash   *crasher
	url     string
	hooks   string
	logger  *slog.Logger
	// platform is rush, a platform with a receiver of its own.
	platform *platformReceiver

	mu       sync.Mutex
	sessions []string
}

// testHooks delivers fast: six attempts within about a second and a half.
var testHooks = delivery.Config{
	Policy: delivery.Policy{Schedule: []time.Duration{50 * time.Millisecond, 100 * time.Millisecond, 200 * time.Millisecond,
		300 * time.Millisecond, 400 * time.Millisecond}, Timeout: 300 * time.Millisecond},
	Breaker: rstore.Breaker{Threshold: 5, Cooldown: 300 * time.Millisecond, MaxCooldown: time.Second},
	Conveyor: conveyor.Config{PollInterval: 5 * time.Millisecond, RetryBase: 10 * time.Millisecond, RetryMax: 100 * time.Millisecond,
		RescueInterval: 10 * time.Millisecond},
}

func setup(t *testing.T, cfg sandbox.Config) *env {
	t.Helper()
	e := &env{t: t, cfg: cfg, pool: testdb.New(t, migrate), cluster: ledgertest.Start(t, 3),
		crash: &crasher{points: map[[2]string]error{}, thaw: make(chan struct{})}, logger: slog.New(slog.DiscardHandler)}
	e.st = store.New(e.pool)
	e.lc = ledger.New(e.cluster.Nodes, ledgertest.Token, 8)
	e.sb = sandbox.New(e.st, e.lc, cfg, e.logger)
	if err := e.sb.Setup(context.Background()); err != nil {
		t.Fatal(err)
	}
	bankSrv := httptest.NewServer(bank.NewServer(e.pool, bank.Config{Slow: 50 * time.Millisecond, Hang: 10 * time.Second}).Handler())
	t.Cleanup(bankSrv.Close)

	// The receiver's address is needed before its handler exists.
	var receiver http.Handler
	hooksSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { receiver.ServeHTTP(w, r) }))
	e.hooks = "http://" + hooksSrv.Listener.Addr().String()
	hooksCfg := testHooks
	hooksCfg.Logger = e.logger
	var err error
	if e.hub, err = webhook.New(e.pool, e.hooks, hooksCfg); err != nil {
		t.Fatal(err)
	}
	rc := e.hub.Receiver(e.logger)
	rc.Hang = 2 * time.Second
	receiver = rc.Handler()
	hooksSrv.Start()
	t.Cleanup(hooksSrv.Close)
	e.st.Outbox, e.sb.Webhooks = e.hub.Publish, e.hub
	ctx, cancel := context.WithCancel(context.Background())
	hubDone := make(chan struct{})
	go func() { e.hub.Run(ctx); close(hubDone) }()
	t.Cleanup(func() { cancel(); <-hubDone })
	e.platform = newPlatformReceiver(t)
	e.sb.Platforms = []sandbox.Platform{{Name: "rush", KeyHash: sandbox.HashKey(e.platform.key), WebhookURL: e.platform.url}}
	e.hub.Platforms = map[string]string{"rush": e.platform.url}
	e.rec = reconcile.New(e.sb, e.hub, e.logger)

	if e.enqueue, err = conveyor.NewClient(e.pool, nil, conveyor.Config{Logger: e.logger}); err != nil {
		t.Fatal(err)
	}
	e.sg = saga.New(e.enqueue, e.st, e.lc, bank.NewClient(bankSrv.URL, 300*time.Millisecond),
		saga.Config{LedgerTimeout: time.Second, MaxAttempts: 1000, Crash: e.crash.at}, e.logger)
	apiSrv := httptest.NewServer(api.New(e.sb, e.logger, api.Options{Saga: e.sg, Webhooks: e.hub, Reconciler: e.rec, ReconcileCooldown: time.Minute}))
	t.Cleanup(apiSrv.Close)
	e.url = apiSrv.URL
	t.Cleanup(func() { close(e.crash.thaw) })
	return e
}

func testConfig() sandbox.Config {
	cfg := sandbox.DefaultConfig
	cfg.LedgerTimeout = 5 * time.Second
	return cfg
}

// worker runs the saga's steps until the returned function stops it, as
// a crash would with shutdown 0: steps under way are cut off.
func (e *env) worker(shutdown time.Duration) (stop func()) {
	e.t.Helper()
	var reg conveyor.Workers
	if err := e.sg.Register(&reg); err != nil {
		e.t.Fatal(err)
	}
	c, err := conveyor.NewClient(e.pool, &reg, conveyor.Config{
		Queues: map[string]int{saga.Queue: 8}, PollInterval: 5 * time.Millisecond, RetryBase: 10 * time.Millisecond,
		RetryMax: 100 * time.Millisecond, RescueInterval: 10 * time.Millisecond, LeaseDuration: time.Second,
		ShutdownTimeout: max(shutdown, time.Nanosecond), Logger: e.logger,
	})
	if err != nil {
		e.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { c.Run(ctx); close(done) }()
	var once sync.Once
	stop = func() { once.Do(func() { cancel(); <-done }) }
	e.t.Cleanup(stop)
	return stop
}

func (e *env) do(method, path, key, body string) (int, map[string]any) {
	e.t.Helper()
	req, err := http.NewRequest(method, e.url+path, strings.NewReader(body))
	if err != nil {
		e.t.Fatal(err)
	}
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	var v map[string]any
	if err = json.Unmarshal(b, &v); err != nil {
		e.t.Fatalf("%s %s: %d %q", method, path, res.StatusCode, b)
	}
	return res.StatusCode, v
}

func (e *env) open() (key, id string) {
	e.t.Helper()
	status, v := e.do("POST", "/v1/sessions", "", "")
	if status != http.StatusCreated {
		e.t.Fatalf("open session: %d %v", status, v)
	}
	e.mu.Lock()
	e.sessions = append(e.sessions, v["id"].(string))
	e.mu.Unlock()
	return v["api_key"].(string), v["id"].(string)
}

// create makes a payment awaiting confirmation and returns its ID.
func (e *env) create(key string, amount int64, scenario payment.Scenario) string {
	e.t.Helper()
	status, v := e.do("POST", "/v1/payments", key, fmt.Sprintf(`{"amount":%d,"scenario":%q}`, amount, scenario))
	if status != http.StatusCreated {
		e.t.Fatalf("create: %d %v", status, v)
	}
	return v["id"].(string)
}

func (e *env) post(key, id, action string) map[string]any {
	e.t.Helper()
	status, v := e.do("POST", "/v1/payments/"+id+"/"+action, key, "")
	if status != http.StatusOK {
		e.t.Fatalf("%s %s: %d %v", action, id, status, v)
	}
	return v
}

// settled waits for a payment's saga to end, and returns the payment.
func (e *env) settled(id string, refund bool) store.Payment {
	e.t.Helper()
	ctx := context.Background()
	var p store.Payment
	for deadline := time.Now().Add(60 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		var err error
		if p, err = store.PaymentByID(ctx, e.pool, id); err != nil {
			e.t.Fatal(err)
		}
		wf := p.WorkflowID
		if refund {
			wf = p.RefundWorkflowID
		}
		if wf == nil {
			continue
		}
		w, err := e.enqueue.GetWorkflow(ctx, *wf)
		if err != nil {
			e.t.Fatal(err)
		}
		switch w.State {
		case conveyor.WorkflowCompleted, conveyor.WorkflowCompensated:
			// The workflow ends after its last step's effects: read again.
			p, err = store.PaymentByID(ctx, e.pool, id)
			if err != nil {
				e.t.Fatal(err)
			}
			return p
		case conveyor.WorkflowCompensationFailed:
			e.t.Fatalf("payment %s: workflow %s: %v", id, w.State, *w.Error)
		}
	}
	e.t.Fatalf("payment %s did not settle: %+v", id, p)
	return p
}

func (e *env) timeline(id string) []string {
	e.t.Helper()
	steps, err := store.Timeline(context.Background(), e.pool, id)
	if err != nil {
		e.t.Fatal(err)
	}
	var out []string
	for _, s := range steps {
		out = append(out, s.Step)
	}
	return out
}

func (e *env) want(p store.Payment, status payment.Status, failure string) {
	e.t.Helper()
	got := ""
	if p.FailureCode != nil {
		got = *p.FailureCode
	}
	if p.Status != status || got != failure || p.RefundRequestedAt != nil && status == payment.Succeeded {
		e.t.Errorf("payment %s (%s): %s %q, want %s %q; timeline %v", p.ID, p.Scenario, p.Status, got, status, failure, e.timeline(p.ID))
	}
}

// checkBooks holds the ledger, the bank and the payments against one
// another once every saga has ended: nothing held, no money lost, nothing
// charged twice.
func (e *env) checkBooks() {
	e.t.Helper()
	ctx := context.Background()
	var fees int64
	for _, ses := range e.sessions {
		ps, err := e.st.Payments(ctx, ses, 100)
		if err != nil {
			e.t.Fatal(err)
		}
		customer, merchant := e.cfg.Funds, e.cfg.MerchantFunds
		for _, p := range ps {
			fee := payment.Fee(p.Amount)
			var charged int64 // what the bank should hold of the customer's money
			switch p.Status {
			case payment.Succeeded:
				customer -= p.Amount
				merchant += p.Amount - fee
				fees += fee
				charged = p.Amount
			case payment.Refunded:
				merchant -= fee
				fees += fee
			case payment.RequiresConfirmation, payment.Failed:
			default:
				e.t.Errorf("payment %s still %s", p.ID, p.Status)
			}
			var approvedCharges, refunded int64
			err := e.pool.QueryRow(ctx, `SELECT
				count(*) FILTER (WHERE kind = 'charge' AND status = 'approved'),
				coalesce(sum(amount) FILTER (WHERE kind = 'refund' AND status = 'approved'), 0)
				FROM settle_bank_operations WHERE id = $1 OR charge_id = $1`, p.ID).Scan(&approvedCharges, &refunded)
			if err != nil {
				e.t.Fatal(err)
			}
			if got := approvedCharges*p.Amount - refunded; got != charged {
				e.t.Errorf("payment %s (%s, %s): the bank holds %d of it, want %d", p.ID, p.Scenario, p.Status, got, charged)
			}
		}
		cust, err := e.lc.Accounts(ctx, sandbox.CustomerAccount(ses), sandbox.MerchantAccount(ses))
		if err != nil || len(cust) != 2 {
			e.t.Fatalf("session %s accounts: %v %v", ses, cust, err)
		}
		for i, want := range []int64{customer, merchant} {
			a := cust[i]
			if ledger.Balance(a) != want || a.DebitsPending != 0 || a.CreditsPending != 0 {
				e.t.Errorf("%s: balance %d, pending %d/%d; want %d", a.ID, ledger.Balance(a), a.DebitsPending, a.CreditsPending, want)
			}
		}
	}
	accts, err := e.lc.Accounts(ctx, sandbox.FeeAccount)
	if err != nil || len(accts) != 1 || ledger.Balance(accts[0]) != fees {
		e.t.Errorf("fees: %+v %v, want %d", accts, err, fees)
	}
	sums, err := e.lc.Sums(ctx)
	if err != nil {
		e.t.Fatal(err)
	}
	if sums.DebitsPosted != sums.CreditsPosted || sums.DebitsPending != 0 || sums.CreditsPending != 0 {
		e.t.Errorf("ledger does not balance: %+v", sums)
	}
	rows, err := e.pool.Query(ctx, `SELECT state, count(*) FROM conveyor_workflows WHERE state NOT IN ('completed', 'compensated') GROUP BY state`)
	if err != nil {
		e.t.Fatal(err)
	}
	for rows.Next() {
		var state string
		var n int
		rows.Scan(&state, &n)
		e.t.Errorf("%d workflows %s", n, state)
	}
	rows.Close()
	e.checkWebhooks()
	if rep := e.reconcile(); !rep.Clean || len(rep.Findings) > 0 {
		e.t.Errorf("reconciliation is not clean: %+v", rep)
	}
}

func (e *env) reconcile() reconcile.Report {
	e.t.Helper()
	rep, err := e.rec.Run(context.Background(), reconcile.TriggerManual)
	if err != nil {
		e.t.Fatal(err)
	}
	return rep
}

// checkWebhooks holds every session's events against its payments, one
// per outcome, and waits for each to be delivered: verified and acted on
// by the session's receiver exactly once.
func (e *env) checkWebhooks() {
	e.t.Helper()
	ctx := context.Background()
	for _, ses := range e.sessions {
		events, err := e.st.Events(ctx, ses, "", 100)
		if err != nil {
			e.t.Fatal(err)
		}
		got := map[string]map[string]int{}
		for _, ev := range events {
			if got[ev.PaymentID] == nil {
				got[ev.PaymentID] = map[string]int{}
			}
			got[ev.PaymentID][ev.Type]++
		}
		ps, err := e.st.Payments(ctx, ses, 100)
		if err != nil {
			e.t.Fatal(err)
		}
		for _, p := range ps {
			want := map[payment.Status][]string{payment.Succeeded: {store.EventSucceeded}, payment.Failed: {store.EventFailed},
				payment.Refunded: {store.EventSucceeded, store.EventRefunded}}[p.Status]
			types := got[p.ID]
			for _, typ := range want {
				if types[typ] != 1 {
					e.t.Errorf("payment %s (%s): %d %s events", p.ID, p.Status, types[typ], typ)
				}
			}
			for typ, n := range types {
				if typ != store.EventRefundFailed && !slices.Contains(want, typ) {
					e.t.Errorf("payment %s (%s): %d %s events", p.ID, p.Status, n, typ)
				}
			}
			failedRefunds := 0
			for _, step := range e.timeline(p.ID) {
				if step == "refund_failed" {
					failedRefunds++
				}
			}
			if types[store.EventRefundFailed] != failedRefunds {
				e.t.Errorf("payment %s: %d refunds failed, %d events say so", p.ID, failedRefunds, types[store.EventRefundFailed])
			}
		}
		var unprocessed, undelivered, processed int
		for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(20 * time.Millisecond) {
			err := e.pool.QueryRow(ctx, `SELECT
				(SELECT count(*) FROM settle_events ev WHERE ev.session_id = $1 AND NOT EXISTS (SELECT 1 FROM settle_webhook_inbox i
					WHERE i.session_id = $1 AND i.event_id = ev.public_id AND i.outcome = 'processed')),
				(SELECT count(*) FROM relay_deliveries d JOIN settle_sessions s ON d.endpoint_id = s.webhook_endpoint_id
					WHERE s.id = $1 AND d.state <> 'succeeded'),
				(SELECT count(*) FROM settle_webhook_inbox WHERE session_id = $1 AND outcome = 'processed')`, ses).Scan(&unprocessed, &undelivered, &processed)
			if err != nil {
				e.t.Fatal(err)
			}
			if unprocessed == 0 && undelivered == 0 || time.Now().After(deadline) {
				break
			}
		}
		if unprocessed != 0 || undelivered != 0 || processed != len(events) {
			e.t.Errorf("session %s: %d events, %d not acted on, %d deliveries unfinished, %d acted on", ses, len(events), unprocessed, undelivered, processed)
		}
	}
}

func TestScenarios(t *testing.T) {
	e := setup(t, testConfig())
	e.worker(time.Second)
	key, _ := e.open()
	cases := []struct {
		scenario payment.Scenario
		status   payment.Status
		failure  string
		steps    []string
	}{
		{payment.ScenarioOK, payment.Succeeded, "", []string{"hold_placed", "bank_approved", "captured"}},
		{payment.ScenarioBankSlow, payment.Succeeded, "", []string{"hold_placed", "bank_approved", "captured"}},
		{payment.ScenarioBankTimeout, payment.Succeeded, "", []string{"hold_placed", "bank_no_answer", "bank_status_checked", "bank_approved", "captured"}},
		{payment.ScenarioDeclined, payment.Failed, bank.CardDeclined, []string{"hold_placed", "bank_declined", "hold_released", "failed"}},
		{payment.ScenarioInsufficientFunds, payment.Failed, bank.InsufficientFunds, []string{"hold_placed", "bank_declined", "hold_released", "failed"}},
	}
	ids := make([]string, len(cases))
	for i, c := range cases {
		ids[i] = e.create(key, 12_345, c.scenario)
		e.post(key, ids[i], "confirm")
	}
	for i, c := range cases {
		p := e.settled(ids[i], false)
		e.want(p, c.status, c.failure)
		if tl := e.timeline(p.ID); !subsequence(tl, c.steps) {
			t.Errorf("%s: timeline %v lacks %v", c.scenario, tl, c.steps)
		}
	}
	// Refund what succeeded: the refund of the timed out payment times out
	// too at first.
	for i, c := range cases {
		if c.status == payment.Succeeded {
			e.post(key, ids[i], "refund")
		}
	}
	for i, c := range cases {
		if c.status != payment.Succeeded {
			continue
		}
		p := e.settled(ids[i], true)
		e.want(p, payment.Refunded, "")
		want := []string{"refund_started", "refund_hold_placed", "bank_refunded", "refunded"}
		if c.scenario == payment.ScenarioBankTimeout {
			want = []string{"refund_started", "refund_hold_placed", "bank_no_answer", "bank_status_checked", "bank_refunded", "refunded"}
		}
		if tl := e.timeline(p.ID); !subsequence(tl, want) {
			t.Errorf("%s refund: timeline %v lacks %v", c.scenario, tl, want)
		}
	}
	e.checkBooks()
}

// subsequence reports whether want appears in got in order.
func subsequence(got, want []string) bool {
	i := 0
	for _, s := range got {
		if i < len(want) && s == want[i] {
			i++
		}
	}
	return i == len(want)
}

// The customer's play money runs out: the ledger refuses the hold, and the
// bank is never asked.
func TestCustomerFundsRunOut(t *testing.T) {
	cfg := testConfig()
	cfg.Funds = 1_000
	e := setup(t, cfg)
	e.worker(time.Second)
	key, _ := e.open()
	id := e.create(key, 1_001, payment.ScenarioOK)
	e.post(key, id, "confirm")
	p := e.settled(id, false)
	e.want(p, payment.Failed, saga.FailInsufficientFunds)
	if tl := e.timeline(id); slices.Contains(tl, "bank_approved") || !subsequence(tl, []string{"hold_refused", "failed"}) {
		t.Errorf("timeline %v", tl)
	}
	e.checkBooks()
}

// Refunds are paid from the merchant's balance and keep the fee. With
// none to start with, a refund waits for the merchant to earn it.
func TestRefundNeedsMerchantBalance(t *testing.T) {
	cfg := testConfig()
	cfg.MerchantFunds = 0
	e := setup(t, cfg)
	e.worker(time.Second)
	key, _ := e.open()
	first := e.create(key, 10_000, payment.ScenarioOK)
	e.post(key, first, "confirm")
	e.settled(first, false)
	e.post(key, first, "refund")
	p := e.settled(first, true)
	e.want(p, payment.Succeeded, "")
	if p.RefundFailureCode == nil || *p.RefundFailureCode != saga.FailMerchantBalance {
		t.Fatalf("refund failure: %v; timeline %v", p.RefundFailureCode, e.timeline(first))
	}
	second := e.create(key, 10_000, payment.ScenarioOK)
	e.post(key, second, "confirm")
	e.settled(second, false)
	// The second refund of the same payment gets transfers of its own.
	e.post(key, first, "refund")
	p = e.settled(first, true)
	e.want(p, payment.Refunded, "")
	if p.RefundFailureCode != nil {
		t.Errorf("refund failure kept: %s", *p.RefundFailureCode)
	}
	e.checkBooks()
}

// A step that fails for good after the bank charged: the charge is given
// back, the hold released and the payment failed. A refund that fails
// after its hold: the hold is released and the payment stays succeeded.
func TestCompensation(t *testing.T) {
	e := setup(t, testConfig())
	e.worker(time.Second)
	key, _ := e.open()
	pay := e.create(key, 5_000, payment.ScenarioBankTimeout)
	e.crash.set(pay, "settle.payment.capture:before", conveyor.Permanent(errors.New("capture impossible")))
	e.post(key, pay, "confirm")
	p := e.settled(pay, false)
	e.want(p, payment.Failed, saga.FailProcessing)
	if tl := e.timeline(pay); !subsequence(tl, []string{"bank_approved", "bank_no_answer", "bank_status_checked", "bank_reversed", "hold_released", "failed"}) {
		t.Errorf("timeline %v", tl)
	}

	ref := e.create(key, 5_000, payment.ScenarioOK)
	e.post(key, ref, "confirm")
	e.settled(ref, false)
	e.crash.set(ref, "settle.refund.bank:before", conveyor.Permanent(errors.New("bank closed")))
	e.post(key, ref, "refund")
	p = e.settled(ref, true)
	e.want(p, payment.Succeeded, "")
	if p.RefundFailureCode == nil || *p.RefundFailureCode != saga.FailProcessing {
		t.Errorf("refund failure: %v", p.RefundFailureCode)
	}
	if tl := e.timeline(ref); !subsequence(tl, []string{"refund_hold_placed", "refund_hold_released", "refund_failed"}) {
		t.Errorf("timeline %v", tl)
	}
	// The failed refund's hold was voided; the next refund holds anew.
	e.post(key, ref, "refund")
	e.want(e.settled(ref, true), payment.Refunded, "")
	e.checkBooks()
}

func points(kinds ...string) []string {
	var out []string
	for _, k := range kinds {
		out = append(out, k+":before", k+":after")
	}
	return out
}

// Every step crashes once, before its effects or after them (and between
// the ledger write and the status change), in every path a payment can
// take. Each crash only repeats the step: the outcome and the books are as
// if nothing had happened.
func TestCrashAtEveryStep(t *testing.T) {
	e := setup(t, testConfig())
	e.worker(time.Second)
	const p, r = "settle.payment.", "settle.refund."
	success := append(points(p+"open", p+"hold", p+"charge", p+"capture"), p+"capture:ledger")
	declined := append(points(p+"open", p+"hold", p+"release", p+"fail"), p+"charge:before")
	refund := append(points(r+"open", r+"hold", r+"bank", r+"complete"), r+"complete:ledger")
	type run struct {
		id, point string
		scenario  payment.Scenario
		refund    bool
	}
	var runs []run
	for _, scenario := range []payment.Scenario{payment.ScenarioOK, payment.ScenarioBankTimeout, payment.ScenarioDeclined} {
		key, _ := e.open()
		pts := success
		if scenario == payment.ScenarioDeclined {
			pts = declined
		}
		for _, pt := range pts {
			id := e.create(key, 2_500, scenario)
			e.crash.set(id, pt, errCrash)
			e.post(key, id, "confirm")
			runs = append(runs, run{id, pt, scenario, false})
		}
		if scenario == payment.ScenarioDeclined {
			continue
		}
		var refunds []run
		for _, pt := range refund {
			id := e.create(key, 2_500, scenario)
			e.post(key, id, "confirm")
			refunds = append(refunds, run{id, pt, scenario, true})
		}
		for _, rn := range refunds {
			e.settled(rn.id, false)
			e.crash.set(rn.id, rn.point, errCrash)
			e.post(key, rn.id, "refund")
		}
		runs = append(runs, refunds...)
	}
	for _, rn := range runs {
		pay := e.settled(rn.id, rn.refund)
		switch {
		case rn.refund:
			e.want(pay, payment.Refunded, "")
		case rn.scenario == payment.ScenarioDeclined:
			e.want(pay, payment.Failed, bank.CardDeclined)
		default:
			e.want(pay, payment.Succeeded, "")
		}
		if left := e.crash.pending(rn.id); len(left) > 0 {
			t.Errorf("%s %s: crash at %v never happened", rn.id, rn.scenario, left)
		}
	}
	t.Logf("%d crash points across %d payments", len(runs), len(runs))
	e.checkBooks()
}

// Payments and refunds of every scenario run at once while the ledger's
// leader is stopped again and again, and the saga worker dies with two
// steps half done, one right after the bank charged, and is replaced.
func TestLeaderStopsAndWorkerDies(t *testing.T) {
	e := setup(t, testConfig())
	stopWorker := e.worker(0)
	const sessions, perSession = 4, 8
	type made struct{ key, id string }
	var mu sync.Mutex
	var all []made
	var keys []string
	for range sessions {
		key, _ := e.open()
		keys = append(keys, key)
	}
	// Reconciliation runs all along. Nothing is wrong, only under way:
	// it must find nothing and touch nothing.
	var runs, unfinished atomic.Int64
	quiet := make(chan struct{})
	reconciled := make(chan []reconcile.Finding, 1)
	go func() {
		var found []reconcile.Finding
		defer func() { reconciled <- found }()
		for {
			select {
			case <-quiet:
				return
			case <-time.After(20 * time.Millisecond):
			}
			rep, err := e.rec.Run(context.Background(), reconcile.TriggerSchedule)
			if err != nil {
				t.Error(err)
				return
			}
			runs.Add(1)
			if rep.Error != nil {
				unfinished.Add(1)
			}
			found = append(found, rep.Findings...)
		}
	}()
	chaos := make(chan struct{})
	go func() {
		defer close(chaos)
		for i := range 4 {
			time.Sleep(150 * time.Millisecond)
			lead := e.cluster.Leader()
			e.cluster.StopNode(lead)
			if i == 1 {
				for deadline := time.Now().Add(10 * time.Second); e.crash.frozen.Load() < 2 && time.Now().Before(deadline); {
					time.Sleep(5 * time.Millisecond)
				}
				stopWorker()
				e.worker(time.Second)
			}
			time.Sleep(200 * time.Millisecond)
			e.cluster.StartNode(lead)
		}
	}()
	// Payments are confirmed all through the chaos.
	var wg sync.WaitGroup
	for _, key := range keys {
		wg.Go(func() {
			for i := range perSession {
				id := e.create(key, int64(1_000+i*137), payment.Scenarios[i%len(payment.Scenarios)])
				if key == keys[0] && i < 2 {
					e.crash.set(id, []string{"settle.payment.charge:after", "settle.payment.hold:after"}[i], errFreeze)
				}
				e.post(key, id, "confirm")
				mu.Lock()
				all = append(all, made{key, id})
				mu.Unlock()
				time.Sleep(150 * time.Millisecond)
			}
		})
	}
	wg.Wait()
	var refunded []string
	for _, m := range all {
		if p := e.settled(m.id, false); p.Status == payment.Succeeded && len(refunded) < 10 {
			e.post(m.key, m.id, "refund")
			refunded = append(refunded, m.id)
		}
	}
	<-chaos
	for _, id := range refunded {
		e.want(e.settled(id, true), payment.Refunded, "")
	}
	for _, m := range all {
		p := e.settled(m.id, false)
		switch payment.Scenario(p.Scenario) {
		case payment.ScenarioDeclined, payment.ScenarioInsufficientFunds:
			if p.Status != payment.Failed {
				t.Errorf("%s: %s", p.ID, p.Status)
			}
		default:
			if p.Status != payment.Succeeded && p.Status != payment.Refunded {
				t.Errorf("%s (%s): %s; timeline %v", p.ID, p.Scenario, p.Status, e.timeline(p.ID))
			}
		}
	}
	close(quiet)
	if found := <-reconciled; len(found) > 0 {
		t.Errorf("reconciliation during the chaos found %+v", found)
	}
	t.Logf("%d reconciliations during the chaos, %d cut short by the ledger", runs.Load(), unfinished.Load())
	e.cluster.Converged()
	e.checkBooks()
	var failed, expired int
	if err := e.pool.QueryRow(context.Background(), `SELECT count(*), count(*) FILTER (WHERE error = 'worker lease expired')
		FROM conveyor_job_errors`).Scan(&failed, &expired); err != nil {
		t.Fatal(err)
	}
	t.Logf("%d payments, %d refunds; %d step attempts failed, %d of them cut off with the worker", len(all), len(refunded), failed, expired)
	if failed == 0 || expired < 2 {
		t.Error("the chaos never got in the way: the test proves nothing")
	}
}
