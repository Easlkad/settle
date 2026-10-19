package fault_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Easlkad/quorum/raft"
	"github.com/Easlkad/settle/fault"
	"github.com/Easlkad/settle/internal/ledgertest"
	"github.com/Easlkad/settle/ledger"
)

func TestKillLeader(t *testing.T) {
	c := ledgertest.Start(t, 3)
	lc := ledger.New(c.Nodes, ledgertest.Token, 2)
	f := fault.New(lc, c.Supervisors(500*time.Millisecond), ledgertest.Token, time.Minute)
	ctx := context.Background()
	if _, err := lc.Write(ctx, ledger.NewAccount("a", 0)); err != nil {
		t.Fatal(err)
	}

	lead := c.Leader()
	killed, term, err := f.KillLeader(ctx)
	if err != nil || killed != lead || term == 0 {
		t.Fatalf("KillLeader = %d, %d, %v; leader was %d", killed, term, err, lead)
	}
	if p := f.Processes(ctx)[killed]; p.State != "killed" || p.RestartAt == 0 {
		t.Fatalf("killed node's process: %+v", p)
	}
	// With a node down, another kill could take the majority: refused.
	if _, _, err := f.KillLeader(ctx); !errors.Is(err, fault.ErrNotReady) {
		t.Fatalf("second kill while a node is down: %v", err)
	}
	// The other two elect a leader and the ledger takes writes meanwhile.
	wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if _, err := lc.Write(wctx, ledger.NewAccount("b", 0)); err != nil {
		t.Fatalf("write with a node down: %v", err)
	}
	// A new leader now leads the two left; killing it would leave one.
	if _, _, err := f.KillLeader(ctx); !errors.Is(err, fault.ErrNotReady) {
		t.Fatalf("kill of the new leader while a node is down: %v", err)
	}
	// The killed node comes back and catches up; a kill works again.
	deadline := time.Now().Add(5 * time.Second)
	for f.Processes(ctx)[killed].State != "running" {
		if time.Now().After(deadline) {
			t.Fatal("the killed node did not restart")
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.Converged()
	var again raft.ID
	for deadline = time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if again, _, err = f.KillLeader(ctx); err == nil {
			break
		}
		if !errors.Is(err, fault.ErrNotReady) || time.Now().After(deadline) {
			t.Fatalf("kill after recovery: %v", err)
		}
	}
	if p := f.Processes(ctx)[again]; p.State != "killed" {
		t.Fatalf("node %d not killed: %+v", again, p)
	}
}

func TestCooldown(t *testing.T) {
	f := fault.New(nil, nil, "", time.Minute)
	release, err := f.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	var cd *fault.CooldownError
	if _, err := f.Reserve(); !errors.As(err, &cd) || cd.Wait <= 59*time.Second {
		t.Fatalf("second reserve: %v", err)
	}
	// A kill that did not happen gives the cooldown back, once.
	release()
	next, err := f.Reserve()
	if err != nil {
		t.Fatalf("reserve after release: %v", err)
	}
	release()
	if _, err := f.Reserve(); !errors.As(err, &cd) {
		t.Fatalf("a second release of the first reservation freed the second: %v", err)
	}
	next()
}

func TestAdminNeedsToken(t *testing.T) {
	c := ledgertest.Start(t, 3)
	lc := ledger.New(c.Nodes, ledgertest.Token, 1)
	f := fault.New(lc, c.Supervisors(time.Second), "wrong", time.Minute)
	c.Leader()
	if got := f.Processes(context.Background()); len(got) != 0 {
		t.Fatalf("processes with a wrong token: %+v", got)
	}
	if _, _, err := f.KillLeader(context.Background()); !errors.Is(err, fault.ErrNotReady) {
		t.Fatalf("kill with a wrong token: %v", err)
	}
}
