package saga_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Easlkad/quorum/raft"
	"github.com/Easlkad/settle/api"
	"github.com/Easlkad/settle/fault"
	"github.com/Easlkad/settle/internal/ledgertest"
	"github.com/Easlkad/settle/payment"
)

// serve points the env's requests at an API with the faults given.
func (e *env) serve(f *fault.Ledger) {
	srv := httptest.NewServer(api.New(e.sb, e.logger, api.Options{Saga: e.sg, Webhooks: e.hub, Reconciler: e.rec,
		ReconcileCooldown: time.Minute, Faults: f, FaultWait: 3 * time.Second}))
	e.t.Cleanup(srv.Close)
	e.url = srv.URL
}

func (e *env) kill(key, paymentID string) (*http.Response, map[string]any) {
	e.t.Helper()
	req, _ := http.NewRequest("POST", e.url+"/v1/faults/ledger-leader", strings.NewReader(fmt.Sprintf(`{"payment":%q}`, paymentID)))
	req.Header.Set("Authorization", "Bearer "+key)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	var v map[string]any
	if err = json.Unmarshal(b, &v); err != nil {
		e.t.Fatalf("kill: %d %q", res.StatusCode, b)
	}
	return res, v
}

func code(v map[string]any) string {
	if e, ok := v["error"].(map[string]any); ok {
		return e["code"].(string)
	}
	return ""
}

// The ledger's leader is killed while a payment is between its hold and
// its capture. A new leader takes over, the payment settles once, and the
// books, the bank, the webhooks and the reconciliation all agree. Kills are
// refused while the killed node is down, and visitors share a cooldown.
func TestKillLeaderMidPayment(t *testing.T) {
	e := setup(t, testConfig())
	e.worker(time.Second)
	admins := e.cluster.Supervisors(2 * time.Second)
	e.serve(fault.New(e.lc, admins, ledgertest.Token, time.Minute))
	key, _ := e.open()

	if res, v := e.kill(key, "pay_nope"); res.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown payment: %d %v", res.StatusCode, v)
	}
	done := e.pay(key, 1000, payment.ScenarioOK)
	for range 2 { // the first refusal gives the cooldown back
		if res, v := e.kill(key, done); res.StatusCode != http.StatusConflict || code(v) != "payment_not_in_flight" {
			t.Fatalf("settled payment: %d %v", res.StatusCode, v)
		}
	}

	lead := e.cluster.Leader()
	victim := e.create(key, 4200, payment.ScenarioBankSlow)
	e.post(key, victim, "confirm")
	res, v := e.kill(key, victim)
	if res.StatusCode != http.StatusOK || v["killed_node"] != float64(lead) {
		t.Fatalf("kill: %d %v, leader was %d", res.StatusCode, v, lead)
	}
	killedTerm := uint64(v["term"].(float64))
	if at, err := time.Parse(time.RFC3339Nano, v["ready_at"].(string)); err != nil || time.Until(at) < 50*time.Second {
		t.Fatalf("ready_at %v: %v", v["ready_at"], err)
	}
	if _, lv := e.do("GET", "/v1/ledger", key, ""); lv["leader_kill_ready_at"] == nil {
		t.Fatalf("the ledger view does not show the cooldown: %v", lv)
	}
	if step := v["after_step"]; !slices.Contains([]any{"hold_placed", "bank_approved"}, step) {
		t.Fatalf("killed after %v", step)
	}

	// Everyone shares the cooldown.
	other := e.create(key, 300, payment.ScenarioBankSlow)
	e.post(key, other, "confirm")
	if res, v := e.kill(key, other); res.StatusCode != http.StatusTooManyRequests || res.Header.Get("Retry-After") == "" {
		t.Fatalf("kill in cooldown: %d %v", res.StatusCode, v)
	}
	// Without a cooldown, a kill is still refused while a node is down.
	e.serve(fault.New(e.lc, admins, ledgertest.Token, 0))
	third := e.create(key, 300, payment.ScenarioBankSlow)
	e.post(key, third, "confirm")
	if res, v := e.kill(key, third); res.StatusCode != http.StatusConflict || code(v) != "ledger_recovering" {
		t.Fatalf("kill with a node down: %d %v", res.StatusCode, v)
	}

	for _, id := range []string{victim, other, third} {
		e.want(e.settled(id, false), payment.Succeeded, "")
	}
	// The payment's capture went through a later term's leader.
	if _, newTerm := e.leaderTerm(); newTerm <= killedTerm {
		t.Fatalf("term %d after the kill, %d before", newTerm, killedTerm)
	}

	// The ledger view shows the kill and balanced books.
	status, lv := e.do("GET", "/v1/ledger", key, "")
	if status != http.StatusOK {
		t.Fatalf("ledger: %d %v", status, lv)
	}
	if tot := lv["totals"].(map[string]any); tot["sum"] != 0.0 || tot["debits_pending"] != tot["credits_pending"] {
		t.Fatalf("totals: %v", tot)
	}
	nodes := lv["nodes"].([]any)
	if len(nodes) != 3 {
		t.Fatalf("nodes: %v", nodes)
	}
	for _, n := range nodes {
		n := n.(map[string]any)
		p, ok := n["process"].(map[string]any)
		if !ok {
			t.Fatalf("node without its process: %v", n)
		}
		if n["id"] == float64(lead) && p["state"] == "running" && p["restarts"] != 1.0 {
			t.Fatalf("killed node: %v", n)
		}
	}

	waitRunning(e, admins)
	e.cluster.Converged()
	e.checkBooks()
	e.checkWebhooks()
	if rep := e.reconcile(); !rep.Clean || len(rep.Findings) != 0 {
		t.Fatalf("reconciliation after the kill: %+v", rep)
	}
}

func (e *env) leaderTerm() (raft.ID, uint64) {
	e.t.Helper()
	lead := e.cluster.Leader()
	st, _ := e.cluster.Status(lead)
	return lead, st.Term
}

// waitRunning waits until every supervisor has its node running again.
func waitRunning(e *env, admins map[raft.ID]string) {
	e.t.Helper()
	f := fault.New(e.lc, admins, ledgertest.Token, 0)
	e.waitFor("every ledger node running", func() bool {
		procs := f.Processes(context.Background())
		for id := range admins {
			if procs[id].State != "running" {
				return false
			}
		}
		return true
	})
}

// The ledger view shows the session its own accounts and transfers, under
// short names, beside the shared ones, and the whole ledger's totals.
func TestLedgerView(t *testing.T) {
	e := setup(t, testConfig())
	e.worker(time.Second)
	key, ses := e.open()
	paid := e.pay(key, 5000, payment.ScenarioOK)
	failed := e.pay(key, 700, payment.ScenarioDeclined)
	otherKey, _ := e.open()
	e.pay(otherKey, 900, payment.ScenarioOK)

	status, v := e.do("GET", "/v1/ledger", key, "")
	if status != http.StatusOK {
		t.Fatalf("ledger: %d %v", status, v)
	}
	balances := map[string]float64{}
	for _, a := range v["accounts"].([]any) {
		a := a.(map[string]any)
		balances[a["account"].(string)] = a["balance"].(float64)
	}
	fee := float64(payment.Fee(5000))
	want := map[string]float64{"customer": float64(e.cfg.Funds - 5000), "merchant": float64(e.cfg.MerchantFunds) + 5000 - fee}
	for acc, b := range want {
		if balances[acc] != b {
			t.Errorf("%s: %v, want %v (all %v)", acc, balances[acc], b, balances)
		}
	}
	if _, ok := balances["bank"]; !ok || len(balances) != 4 {
		t.Errorf("accounts: %v", balances)
	}
	var ids []string
	for _, x := range v["transfers"].([]any) {
		x := x.(map[string]any)
		id := x["id"].(string)
		if strings.HasPrefix(id, "ses_") || strings.Contains(x["debit"].(string)+x["credit"].(string), ses) {
			t.Errorf("transfer shown under its long name: %v", x)
		}
		ids = append(ids, id)
	}
	for _, id := range []string{paid + ":hold", paid + ":post", paid + ":fee", failed + ":hold", failed + ":void", "fund"} {
		if !slices.Contains(ids, id) {
			t.Errorf("transfer %s missing from %v", id, ids)
		}
	}
	if ids[0] == "fund" {
		t.Errorf("transfers not newest first: %v", ids)
	}
	if tot := v["totals"].(map[string]any); tot["sum"] != 0.0 || tot["open"] != 0.0 {
		t.Errorf("totals: %v", tot)
	}
	if v["leader"] == 0.0 || len(v["nodes"].([]any)) != 3 {
		t.Errorf("nodes: leader %v, %v", v["leader"], v["nodes"])
	}
	if _, ok := v["nodes"].([]any)[0].(map[string]any)["process"]; ok {
		t.Errorf("a process shown without supervisors: %v", v["nodes"])
	}
}
