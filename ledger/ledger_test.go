package ledger_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	qledger "github.com/Easlkad/quorum/ledger"
	"github.com/Easlkad/settle/internal/ledgertest"
	"github.com/Easlkad/settle/ledger"
)

// write sends a batch until the ledger answers, again under the same IDs
// whenever the outcome is unknown, and returns the codes and whether the
// ledger refused it. Each try gets little time, so tries during an election
// give up with the outcome unknown.
func write(t *testing.T, cl *ledger.Client, retries *atomic.Int64, events ...ledger.Event) ([]ledger.Code, error) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); {
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		codes, err := cl.Write(ctx, events...)
		cancel()
		if _, refused := ledger.Refused(err); err == nil || refused {
			return codes, err
		}
		retries.Add(1)
	}
	t.Fatal("ledger did not answer in 20s")
	return nil, nil
}

func read(t *testing.T, cl *ledger.Client, ids ...string) []ledger.Account {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	a, err := cl.Accounts(ctx, ids...)
	if err != nil {
		t.Fatal(err)
	}
	if len(a) != len(ids) {
		t.Fatalf("found %d of accounts %v", len(a), ids)
	}
	return a
}

// Customers pay merchants in two steps, a hold and then a capture or a
// release, while the leader is stopped and started again and again. Every
// write whose outcome is unknown is sent again. In the end no payment was
// taken twice, no hold is left, every balance is what the payments add up
// to and debits equal credits.
func TestPaymentsSurviveLeaderStops(t *testing.T) {
	const (
		workers = 6
		funds   = 1_000_000 // more than any run spends
	)
	c := ledgertest.Start(t, 3)
	cl := ledger.New(c.Nodes, ledgertest.Token, 4)
	var retries, exists atomic.Int64

	setup := []ledger.Event{ledger.NewAccount("bank", 0)}
	for w := range workers {
		cust, shop := fmt.Sprintf("w%d:cust", w), fmt.Sprintf("w%d:shop", w)
		setup = append(setup, ledger.NewAccount(cust, ledger.DebitsMustNotExceedCredits),
			ledger.NewAccount(shop, ledger.DebitsMustNotExceedCredits),
			ledger.NewTransfer(fmt.Sprintf("w%d:fund", w), "bank", cust, funds, 0, "fund"))
	}
	if _, err := write(t, cl, &retries, setup...); err != nil {
		t.Fatal(err)
	}

	var (
		done   atomic.Bool
		wg     sync.WaitGroup
		mu     sync.Mutex
		posted = make([]uint64, workers)
		count  = make([]int, workers)
	)
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cust, shop := fmt.Sprintf("w%d:cust", w), fmt.Sprintf("w%d:shop", w)
			var sum uint64
			for i := 0; !done.Load() || i < 10; i++ {
				id := fmt.Sprintf("w%d:p%d", w, i)
				amount := uint64(1 + (i*37+w*11)%120)
				if _, err := write(t, cl, &retries, ledger.NewTransfer(id+":hold", cust, shop, amount, ledger.Pending, "hold")); err != nil {
					t.Errorf("%s hold: %v", id, err)
					return
				}
				settle := ledger.Post(id+":capture", id+":hold", "capture")
				if i%4 == 3 {
					settle = ledger.Void(id+":release", id+":hold", "release")
				}
				// The second send is a retry nobody needed: it must change
				// nothing.
				for range 2 {
					codes, err := write(t, cl, &retries, settle)
					if err != nil {
						t.Errorf("%s settle: %v", id, err)
						return
					}
					if codes[0] == qledger.Exists {
						exists.Add(1)
					}
				}
				if i%4 != 3 {
					sum += amount
				}
				// A read through any session sees every write that has
				// returned.
				if got := read(t, cl, cust, shop); ledger.Balance(got[0]) != funds-int64(sum) || ledger.Balance(got[1]) != int64(sum) ||
					got[0].DebitsPending != 0 {
					t.Errorf("%s: customer %+v, merchant %+v; want %d paid", id, got[0], got[1], sum)
					return
				}
				mu.Lock()
				posted[w], count[w] = sum, i+1
				mu.Unlock()
			}
		}()
	}

	for range 4 {
		time.Sleep(400 * time.Millisecond)
		l := c.Leader()
		c.StopNode(l)
		time.Sleep(400 * time.Millisecond)
		c.StartNode(l)
	}
	done.Store(true)
	wg.Wait()
	if t.Failed() {
		return
	}
	c.Converged()

	// More than the balance cannot be held.
	if _, err := write(t, cl, &retries, ledger.NewTransfer("w0:big", "w0:cust", "w0:shop", funds, ledger.Pending, "")); err == nil {
		t.Fatal("held more than the customer has")
	} else if code, _ := ledger.Refused(err); code != qledger.ExceedsCredits {
		t.Fatalf("overdraft refused with %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	sums, err := cl.Sums(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sums.DebitsPosted != sums.CreditsPosted || sums.DebitsPending != 0 || sums.CreditsPending != 0 || sums.Open != 0 {
		t.Fatalf("sums %+v", sums)
	}
	total := 0
	for w := range workers {
		got := read(t, cl, fmt.Sprintf("w%d:cust", w), fmt.Sprintf("w%d:shop", w))
		if ledger.Balance(got[0]) != funds-int64(posted[w]) || ledger.Balance(got[1]) != int64(posted[w]) {
			t.Errorf("worker %d: customer %+v, merchant %+v; want %d paid", w, got[0], got[1], posted[w])
		}
		total += count[w]
	}
	nodes := cl.Nodes(ctx)
	if len(nodes) != 3 {
		t.Fatalf("%d nodes answered", len(nodes))
	}
	for id, st := range nodes {
		if st.Service != "ledger" {
			t.Fatalf("node %d runs %q", id, st.Service)
		}
	}
	if exists.Load() < int64(total) {
		t.Fatalf("%d repeated settlements answered Exists, want at least %d", exists.Load(), total)
	}
	t.Logf("%d payments, %d writes sent again after an unknown outcome", total, retries.Load())
}

func TestRefusedError(t *testing.T) {
	err := error(&ledger.RefusedError{Codes: []ledger.Code{qledger.BatchFailed, qledger.CreditNotFound}})
	if code, ok := ledger.Refused(fmt.Errorf("wrapped: %w", err)); !ok || code != qledger.CreditNotFound {
		t.Fatalf("Refused = %v, %t", code, ok)
	}
	if _, ok := ledger.Refused(errors.New("timeout")); ok {
		t.Fatal("a plain error counts as refused")
	}
}
