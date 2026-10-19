package saga_test

import (
	"context"
	"testing"
	"time"

	"github.com/Easlkad/settle/payment"
	"github.com/Easlkad/settle/saga"
)

// The cleanup removes the sagas of closed sessions, with their steps, jobs
// and errors, and nothing a payment still points at, nothing too recent,
// nothing that failed to compensate and nothing that is not a saga.
func TestCleanup(t *testing.T) {
	e := setup(t, testConfig())
	e.sg.Cleanup = saga.Cleanup{Age: 0, Batch: 100, MaxBatches: 1}
	e.worker(time.Second)
	ctx := context.Background()

	keyA, sesA := e.open()
	ok := e.create(keyA, 5_000, payment.ScenarioOK)
	e.post(keyA, ok, "confirm")
	e.settled(ok, false)
	e.post(keyA, ok, "refund")
	e.settled(ok, true)
	declined := e.create(keyA, 5_000, payment.ScenarioDeclined)
	e.post(keyA, declined, "confirm")
	e.settled(declined, false)
	keyB, _ := e.open()
	kept := e.create(keyB, 5_000, payment.ScenarioOK)
	e.post(keyB, kept, "confirm")
	e.settled(kept, false)

	var ghost, other int64
	if err := e.pool.QueryRow(ctx, `INSERT INTO conveyor_workflows (name, state, finished_at)
		VALUES ('payment pay_ghost', 'compensation_failed', now() - interval '1 day') RETURNING id`).Scan(&ghost); err != nil {
		t.Fatal(err)
	}
	if err := e.pool.QueryRow(ctx, `INSERT INTO conveyor_workflows (name, state, finished_at)
		VALUES ('something else', 'completed', now() - interval '1 day') RETURNING id`).Scan(&other); err != nil {
		t.Fatal(err)
	}
	var sagasA []int64
	if err := e.pool.QueryRow(ctx, `SELECT array_agg(id) FROM conveyor_workflows WHERE name = ANY($1)`,
		[]string{"payment " + ok, "refund " + ok, "payment " + declined}).Scan(&sagasA); err != nil || len(sagasA) != 3 {
		t.Fatalf("session A's sagas: %v %v", sagasA, err)
	}
	count := func(query string, args ...any) int {
		t.Helper()
		var n int
		if err := e.pool.QueryRow(ctx, query, args...).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	jobsA := count(`SELECT count(*) FROM conveyor_jobs WHERE workflow_id = ANY($1)`, sagasA)
	if jobsA < 8 || count(`SELECT count(*) FROM conveyor_job_errors e JOIN conveyor_jobs j ON j.id = e.job_id WHERE j.workflow_id = ANY($1)`, sagasA) == 0 {
		t.Fatalf("session A: %d jobs, no errors: the declined charge should have left one", jobsA)
	}

	clean := func(c saga.Cleanup) (int64, int64) {
		t.Helper()
		n, j, err := e.sg.Clean(ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		return n, j
	}
	// Every saga is pointed at by a payment: the refund's saga by its
	// refund_workflow_id.
	if n, j := clean(saga.Cleanup{Age: 0, Batch: 1, MaxBatches: 10}); n != 0 || j != 0 {
		t.Fatalf("open sessions: %d sagas, %d jobs deleted", n, j)
	}
	if _, err := e.pool.Exec(ctx, `UPDATE settle_sessions SET expires_at = now() - interval '1 hour' WHERE id = $1`, sesA); err != nil {
		t.Fatal(err)
	}
	if closed, err := e.sb.Close(ctx, sesA); err != nil || !closed {
		t.Fatalf("close: %v %v", closed, err)
	}
	if n, _ := clean(saga.Cleanup{Age: time.Hour, Batch: 100, MaxBatches: 1}); n != 0 {
		t.Fatalf("%d recent sagas deleted", n)
	}
	// A batch at a time, until less than a batch is left.
	if n, j := clean(saga.Cleanup{Age: 0, Batch: 1, MaxBatches: 10}); n != 3 || j != int64(jobsA) {
		t.Fatalf("closed session: %d sagas, %d jobs deleted, want 3, %d", n, j, jobsA)
	}
	if n := count(`SELECT (SELECT count(*) FROM conveyor_workflows WHERE id = ANY($1))
		+ (SELECT count(*) FROM conveyor_workflow_steps WHERE workflow_id = ANY($1))
		+ (SELECT count(*) FROM conveyor_jobs WHERE workflow_id = ANY($1))`, sagasA); n != 0 {
		t.Errorf("%d rows of session A's sagas left", n)
	}
	if n := count(`SELECT count(*) FROM conveyor_job_errors e WHERE NOT EXISTS (SELECT FROM conveyor_jobs j WHERE j.id = e.job_id)`); n != 0 {
		t.Errorf("%d job errors left without their job", n)
	}
	if n := count(`SELECT count(*) FROM conveyor_workflows w JOIN settle_payments p ON p.workflow_id = w.id WHERE p.id = $1`, kept); n != 1 {
		t.Errorf("session B's saga: %d", n)
	}
	if n := count(`SELECT count(*) FROM conveyor_workflows WHERE id = ANY($1)`, []int64{ghost, other}); n != 2 {
		t.Errorf("%d of the ghost and the other workflow left", n)
	}

	// Scheduled, through conveyor: each run removes the scheduled jobs that
	// finished before it, so they do not pile up either.
	if err := e.enqueue.UpsertPeriodic(ctx, saga.CleanupPeriodic("@every 1s")); err != nil {
		t.Fatal(err)
	}
	finished := `SELECT count(*) FROM conveyor_jobs WHERE kind = 'settle.cleanup' AND state = 'completed'`
	deadline := time.Now().Add(10 * time.Second)
	for count(finished) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the scheduled cleanup never ran")
		}
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(3500 * time.Millisecond)
	if n := count(finished); n > 2 {
		t.Errorf("%d finished cleanup jobs kept", n)
	}

	if _, err := e.pool.Exec(ctx, `DELETE FROM conveyor_workflows WHERE id = $1`, ghost); err != nil {
		t.Fatal(err)
	}
	// The books cannot be held against the payments here (the fees account
	// keeps the closed session's fees), but the reconciliation finds
	// nothing amiss without the sagas it no longer needs.
	if rep := e.reconcile(); !rep.Clean {
		t.Errorf("reconciliation: %+v", rep)
	}
}
