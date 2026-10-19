package bank_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/Easlkad/settle/bank"
	"github.com/Easlkad/settle/internal/testdb"
	"github.com/Easlkad/settle/store"
	"github.com/jackc/pgx/v5/pgxpool"
)

func setup(t *testing.T, timeout time.Duration) (*bank.Client, *pgxpool.Pool) {
	t.Helper()
	pool := testdb.New(t, store.Migrate)
	srv := httptest.NewServer(bank.NewServer(pool, bank.Config{Slow: slow, Hang: 5 * time.Second}).Handler())
	t.Cleanup(srv.Close)
	return bank.NewClient(srv.URL, timeout), pool
}

const slow = 600 * time.Millisecond

func charge(id, scenario string) bank.ChargeRequest {
	return bank.ChargeRequest{ID: id, Merchant: "ses_a", Amount: 500, Scenario: scenario}
}

func TestChargeScenarios(t *testing.T) {
	c, _ := setup(t, 2*time.Second)
	ctx := context.Background()
	for _, tc := range []struct{ scenario, status, decline string }{
		{"ok", bank.Approved, ""},
		{"bank_slow", bank.Approved, ""},
		{"declined", bank.Declined, bank.CardDeclined},
		{"insufficient_funds", bank.Declined, bank.InsufficientFunds},
	} {
		start := time.Now()
		op, err := c.Charge(ctx, charge("pay_"+tc.scenario, tc.scenario))
		if err != nil {
			t.Fatalf("%s: %v", tc.scenario, err)
		}
		if took := time.Since(start); tc.scenario == "bank_slow" && took < slow {
			t.Errorf("%s answered in %v", tc.scenario, took)
		}
		if op.Status != tc.status || tc.decline != "" && (op.DeclineCode == nil || *op.DeclineCode != tc.decline) {
			t.Errorf("%s: %+v", tc.scenario, op)
		}
		// Asked again, the bank answers what it decided, at once.
		start = time.Now()
		again, err := c.Charge(ctx, charge("pay_"+tc.scenario, tc.scenario))
		if err != nil || again.Status != op.Status || !again.CreatedAt.Equal(op.CreatedAt) || time.Since(start) > slow/2 {
			t.Errorf("%s repeated: %+v %v", tc.scenario, again, err)
		}
		got, err := c.Lookup(ctx, bank.Charge, "pay_"+tc.scenario)
		if err != nil || got.Status != op.Status {
			t.Errorf("%s lookup: %+v %v", tc.scenario, got, err)
		}
	}
	if _, err := c.Charge(ctx, bank.ChargeRequest{ID: "pay_ok", Merchant: "ses_a", Amount: 501, Scenario: "ok"}); !errors.Is(err, bank.ErrConflict) {
		t.Errorf("reused reference: %v", err)
	}
	if _, err := c.Lookup(ctx, bank.Charge, "pay_never"); !errors.Is(err, bank.ErrNotFound) {
		t.Errorf("unknown charge: %v", err)
	}
	if _, err := c.Lookup(ctx, bank.Refund, "pay_ok"); !errors.Is(err, bank.ErrNotFound) {
		t.Errorf("a charge looked up as a refund: %v", err)
	}
}

// The bank_timeout scenario charges but never answers; the lookup tells.
func TestTimeoutChargesWithoutAnswering(t *testing.T) {
	c, pool := setup(t, 200*time.Millisecond)
	ctx := context.Background()
	_, err := c.Charge(ctx, charge("pay_t", "bank_timeout"))
	if err == nil || errors.Is(err, bank.ErrNotFound) || errors.Is(err, bank.ErrConflict) {
		t.Fatalf("want no answer, got %v", err)
	}
	op, err := c.Lookup(ctx, bank.Charge, "pay_t")
	if err != nil || op.Status != bank.Approved {
		t.Fatalf("lookup after timeout: %+v %v", op, err)
	}
	// Sending it again does not charge again, and answers.
	if op, err = c.Charge(ctx, charge("pay_t", "bank_timeout")); err != nil || op.Status != bank.Approved {
		t.Fatalf("resend: %+v %v", op, err)
	}
	var n int
	if err = pool.QueryRow(ctx, `SELECT count(*) FROM settle_bank_operations`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("%d operations, %v", n, err)
	}
}

func TestConcurrentChargesChargeOnce(t *testing.T) {
	c, pool := setup(t, 2*time.Second)
	ctx := context.Background()
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			if op, err := c.Charge(ctx, charge("pay_c", "ok")); err != nil || op.Status != bank.Approved {
				t.Errorf("%+v %v", op, err)
			}
		})
	}
	wg.Wait()
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM settle_bank_operations`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("%d operations, %v", n, err)
	}
}

func TestRefunds(t *testing.T) {
	c, _ := setup(t, 2*time.Second)
	ctx := context.Background()
	for _, id := range []string{"pay_ok", "pay_no"} {
		scenario := map[string]string{"pay_ok": "ok", "pay_no": "declined"}[id]
		if _, err := c.Charge(ctx, charge(id, scenario)); err != nil {
			t.Fatal(err)
		}
	}
	refund := func(id, chargeID, merchant string, amount int64) bank.Operation {
		t.Helper()
		op, err := c.Refund(ctx, bank.RefundRequest{ID: id, ChargeID: chargeID, Merchant: merchant, Amount: amount})
		if err != nil {
			t.Fatalf("refund %s: %v", id, err)
		}
		return op
	}
	declined := func(op bank.Operation, code string) {
		t.Helper()
		if op.Status != bank.Declined || op.DeclineCode == nil || *op.DeclineCode != code {
			t.Errorf("want declined %s: %+v", code, op)
		}
	}
	declined(refund("r_unknown", "pay_none", "ses_a", 500), bank.ChargeNotFound)
	declined(refund("r_other", "pay_ok", "ses_b", 500), bank.ChargeNotFound)
	declined(refund("r_declined", "pay_no", "ses_a", 500), bank.ChargeNotApproved)
	declined(refund("r_big", "pay_ok", "ses_a", 501), bank.ExceedsCharge)
	if op := refund("r_1", "pay_ok", "ses_a", 500); op.Status != bank.Approved {
		t.Fatalf("refund: %+v", op)
	}
	if op := refund("r_1", "pay_ok", "ses_a", 500); op.Status != bank.Approved {
		t.Fatalf("repeated refund: %+v", op)
	}
	// One approved refund per charge, whatever the reference.
	declined(refund("r_2", "pay_ok", "ses_a", 500), bank.AlreadyRefunded)
	if _, err := c.Refund(ctx, bank.RefundRequest{ID: "r_1", ChargeID: "pay_ok", Merchant: "ses_a", Amount: 400}); !errors.Is(err, bank.ErrConflict) {
		t.Errorf("reused refund reference: %v", err)
	}
	if op, err := c.Lookup(ctx, bank.Refund, "r_1"); err != nil || op.Status != bank.Approved || *op.ChargeID != "pay_ok" {
		t.Errorf("lookup refund: %+v %v", op, err)
	}
	// An unknown charge's refund is not recorded.
	if _, err := c.Lookup(ctx, bank.Refund, "r_unknown"); !errors.Is(err, bank.ErrNotFound) {
		t.Errorf("unknown charge's refund was kept: %v", err)
	}
}
