package saga_test

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/Easlkad/conveyor"

	"github.com/Easlkad/settle/ledger"
	"github.com/Easlkad/settle/payment"
	"github.com/Easlkad/settle/reconcile"
	"github.com/Easlkad/settle/saga"
	"github.com/Easlkad/settle/sandbox"
	"github.com/Easlkad/settle/store"
)

func (e *env) write(events ...ledger.Event) {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := e.lc.Write(ctx, events...); err != nil {
		e.t.Fatal(err)
	}
}

// kinds counts a report's findings by kind and whether they were fixed.
func kinds(rep reconcile.Report) map[string]int {
	out := map[string]int{}
	for _, f := range rep.Findings {
		k := f.Kind
		if f.Fixed {
			k += " fixed"
		}
		out[k]++
	}
	return out
}

func sameKinds(got, want map[string]int) bool {
	if len(got) != len(want) {
		return false
	}
	for k, n := range want {
		if got[k] != n {
			return false
		}
	}
	return true
}

var gaveUp = conveyor.Permanent(errors.New("gave up"))

// Everything reconciliation may put right, gone wrong at once: holds whose
// write landed after the saga released them, a refund the bank made after
// the saga gave up on it, a session gone but its accounts and endpoint not.
// One run puts it all right, the next finds nothing, and the books hold.
func TestReconcileFixes(t *testing.T) {
	e := setup(t, testConfig())
	e.worker(time.Second)
	key, ses := e.open()
	ctx := context.Background()

	// A payment hold that arrives after the failed payment released it.
	late := e.create(key, 1_500, payment.ScenarioOK)
	e.crash.set(late, "settle.payment.hold:before", gaveUp)
	e.post(key, late, "confirm")
	e.want(e.settled(late, false), payment.Failed, saga.FailProcessing)
	e.write(ledger.NewTransfer(ses+":"+late+":hold", sandbox.CustomerAccount(ses), sandbox.BankAccount, 1_500, ledger.Pending, "late"))

	// The same for a refund hold: the refund failed, then its hold landed.
	refundHold := e.pay(key, 2_500, payment.ScenarioOK)
	e.crash.set(refundHold, "settle.refund.hold:before", gaveUp)
	e.post(key, refundHold, "refund")
	e.want(e.settled(refundHold, true), payment.Succeeded, "")
	e.write(ledger.NewTransfer(ses+":"+refundHold+":r1hold", sandbox.MerchantAccount(ses), sandbox.BankAccount, 2_500, ledger.Pending, "late"))

	// The bank refunded, then the saga gave up recording it and released
	// the merchant's hold.
	unrecorded := e.pay(key, 3_500, payment.ScenarioBankTimeout)
	e.crash.set(unrecorded, "settle.refund.complete:before", gaveUp)
	e.post(key, unrecorded, "refund")
	if p := e.settled(unrecorded, true); p.Status != payment.Succeeded || p.RefundFailureCode == nil {
		t.Fatalf("refund should have failed: %+v", p)
	}

	// A session gone, leaving accounts with a hold, and an endpoint.
	const ghost = "ses_ghost000000000000"
	e.write(ledger.NewAccount(ghost+":customer", ledger.DebitsMustNotExceedCredits),
		ledger.NewTransfer(ghost+":fund", sandbox.BankAccount, ghost+":customer", 777, 0, "funds"),
		ledger.NewTransfer(ghost+":pay_x:hold", ghost+":customer", sandbox.BankAccount, 100, ledger.Pending, "hold"))
	if _, err := e.hub.Open(ctx, store.Session{ID: ghost}); err != nil {
		t.Fatal(err)
	}

	rep := e.reconcile()
	want := map[string]int{reconcile.StuckHold + " fixed": 3, reconcile.RefundNotRecorded + " fixed": 1,
		reconcile.OrphanAccounts + " fixed": 1, reconcile.OrphanEndpoint + " fixed": 1}
	if !rep.Clean || rep.Open != 0 || !sameKinds(kinds(rep), want) {
		t.Fatalf("got %v, want %v: %+v", kinds(rep), want, rep.Findings)
	}
	p, err := store.PaymentByID(ctx, e.pool, unrecorded)
	if err != nil || p.Status != payment.Refunded || p.RefundFailureCode != nil || !slices.Contains(e.timeline(unrecorded), "refund_reconciled") {
		t.Fatalf("unrecorded refund: %+v %v; timeline %v", p, err, e.timeline(unrecorded))
	}
	if left, err := e.lc.ListAccounts(ctx, ghost); err != nil || len(left) != 0 {
		t.Fatalf("ghost accounts: %+v %v", left, err)
	}
	// The refund whose stray hold was voided can be made again.
	e.post(key, refundHold, "refund")
	e.want(e.settled(refundHold, true), payment.Refunded, "")
	if rep := e.reconcile(); !rep.Clean || len(rep.Findings) != 0 {
		t.Fatalf("second run: %+v", rep)
	}
	e.checkBooks()
}

// What needs a person is reported, and stays reported until it is put
// right: a saga that could not undo itself, a bank holding money of a
// failed payment, a balance its payments do not explain. A session sees the
// findings about itself and only a count of the others.
func TestReconcileReportsWhatItCannotFix(t *testing.T) {
	e := setup(t, testConfig())
	e.worker(time.Second)
	key, ses := e.open()
	other, _ := e.open()
	ctx := context.Background()

	status, v := e.do("POST", "/v1/reconciliation", other, "")
	if status != http.StatusOK || v["clean"] != true {
		t.Fatalf("first run: %d %v", status, v)
	}
	if status, v := e.do("POST", "/v1/reconciliation", other, ""); status != http.StatusTooManyRequests {
		t.Fatalf("second run at once: %d %v", status, v)
	}

	// The refund is recorded in the ledger, then the step gives up: undoing
	// the hold fails, as it is posted, and the saga stops half undone.
	stuck := e.pay(key, 2_000, payment.ScenarioOK)
	e.crash.set(stuck, "settle.refund.complete:ledger", gaveUp)
	e.post(key, stuck, "refund")
	e.waitFor("the refund saga to fail", func() bool {
		p, err := store.PaymentByID(ctx, e.pool, stuck)
		if err != nil || p.RefundWorkflowID == nil {
			return false
		}
		w, err := e.enqueue.GetWorkflow(ctx, *p.RefundWorkflowID)
		return err == nil && w.State == conveyor.WorkflowCompensationFailed
	})
	declined := e.pay(key, 3_000, payment.ScenarioDeclined)
	if _, err := e.pool.Exec(ctx, `UPDATE settle_bank_operations SET status = 'approved', decline_code = NULL WHERE id = $1`, declined); err != nil {
		t.Fatal(err)
	}
	e.write(ledger.NewTransfer(ses+":stray", sandbox.BankAccount, sandbox.CustomerAccount(ses), 1, 0, "stray"))

	// The refund is put right; its payment moved during the run, so the
	// session's balances wait for the next.
	rep := e.reconcile()
	want := map[string]int{reconcile.RefundNotRecorded + " fixed": 1, reconcile.CompensationFailed: 1, reconcile.BankMismatch: 1}
	if rep.Clean || !sameKinds(kinds(rep), want) {
		t.Fatalf("got %v, want %v: %+v", kinds(rep), want, rep.Findings)
	}
	e.want(e.settled(stuck, false), payment.Refunded, "")
	rep = e.reconcile()
	want = map[string]int{reconcile.CompensationFailed: 1, reconcile.BankMismatch: 1, reconcile.BalanceMismatch: 1}
	if rep.Clean || rep.Open != 3 || !sameKinds(kinds(rep), want) {
		t.Fatalf("got %v, want %v: %+v", kinds(rep), want, rep.Findings)
	}
	for _, f := range rep.Findings {
		if f.Session != ses || f.Fixed || f.Detail == "" {
			t.Errorf("finding %+v", f)
		}
	}

	status, v = e.do("GET", "/v1/reconciliation", other, "")
	if status != http.StatusOK || v["clean"] != false || len(v["findings"].([]any)) != 0 || v["other_sessions_findings"] != 3.0 {
		t.Fatalf("seen from another session: %d %v", status, v)
	}
	if status, v = e.do("GET", "/v1/reconciliation", key, ""); status != http.StatusOK || len(v["findings"].([]any)) != 3 {
		t.Fatalf("seen from the session: %d %v", status, v)
	}

	// Put right by hand, two of them go; the half undone saga stays.
	e.write(ledger.NewTransfer(ses+":stray_back", sandbox.CustomerAccount(ses), sandbox.BankAccount, 1, 0, "stray back"))
	if _, err := e.pool.Exec(ctx, `UPDATE settle_bank_operations SET status = 'declined', decline_code = 'card_declined' WHERE id = $1`, declined); err != nil {
		t.Fatal(err)
	}
	rep = e.reconcile()
	if want := map[string]int{reconcile.CompensationFailed: 1}; rep.Clean || !sameKinds(kinds(rep), want) {
		t.Fatalf("got %v, want %v", kinds(rep), want)
	}
}
