package saga

import (
	"context"
	"time"

	"github.com/Easlkad/conveyor"
)

// Cleanup is what the scheduled cleanup removes from conveyor's tables, which
// would otherwise keep every saga that ever ran.
type Cleanup struct {
	// Age is how long a saga or a scheduled job stays after it finished.
	Age time.Duration
	// Batch is the most sagas deleted in one statement; a run repeats it
	// until less than a batch is left, at most MaxBatches times.
	Batch, MaxBatches int
}

// DefaultCleanup keeps an hour of finished sagas, longer than a session
// usually lives once its payments are done.
var DefaultCleanup = Cleanup{Age: time.Hour, Batch: 500, MaxBatches: 40}

// Kinds of the scheduled jobs settle runs besides the sagas' steps. Their
// finished jobs are removed with the sagas.
var scheduledKinds = []string{"settle.reconcile", cleanupArgs{}.Kind()}

// Clean deletes the sagas that finished more than c.Age ago and that no
// payment points at any more, with their steps, jobs and job errors, and
// the finished scheduled jobs as old. A saga that failed to compensate
// stays: the reconciliation reports it and it is looked at by hand.
//
// Steps and jobs reference each other, so a saga goes in one statement:
// the foreign keys are checked at its end, when both sides are gone.
func (s *Saga) Clean(ctx context.Context, c Cleanup) (sagas, jobs int64, err error) {
	age := c.Age.Seconds()
	for range max(c.MaxBatches, 1) {
		var n, j int64
		err = s.store.Pool().QueryRow(ctx, `
WITH w AS (
  SELECT id FROM conveyor_workflows
  WHERE state IN ('completed', 'compensated') AND finished_at < now() - make_interval(secs => $1)
    AND (name LIKE 'payment %' OR name LIKE 'refund %')
    AND id NOT IN (SELECT workflow_id FROM settle_payments WHERE workflow_id IS NOT NULL
                   UNION ALL SELECT refund_workflow_id FROM settle_payments WHERE refund_workflow_id IS NOT NULL)
  ORDER BY id LIMIT $2
  FOR UPDATE SKIP LOCKED
), j AS (
  DELETE FROM conveyor_jobs WHERE workflow_id IN (SELECT id FROM w) RETURNING 1
), steps AS (
  DELETE FROM conveyor_workflow_steps WHERE workflow_id IN (SELECT id FROM w)
), d AS (
  DELETE FROM conveyor_workflows WHERE id IN (SELECT id FROM w) RETURNING 1
)
SELECT (SELECT count(*) FROM d), (SELECT count(*) FROM j)`, age, c.Batch).Scan(&n, &j)
		if err != nil {
			return sagas, jobs, err
		}
		sagas, jobs = sagas+n, jobs+j
		if n < int64(c.Batch) {
			break
		}
	}
	tag, err := s.store.Pool().Exec(ctx, `DELETE FROM conveyor_jobs WHERE workflow_id IS NULL AND kind = ANY($1)
 AND state IN ('completed', 'cancelled', 'discarded') AND finished_at < now() - make_interval(secs => $2)`, scheduledKinds, age)
	return sagas, jobs + tag.RowsAffected(), err
}

// The scheduled cleanup is a periodic conveyor job.
type cleanupArgs struct{}

func (cleanupArgs) Kind() string { return "settle.cleanup" }

// CleanupPeriodic is the scheduled cleanup, every spec, on Queue.
func CleanupPeriodic(spec string) conveyor.PeriodicJob {
	return conveyor.PeriodicJob{Name: "settle.cleanup", Spec: spec, Args: cleanupArgs{},
		Options: conveyor.EnqueueOptions{Queue: Queue, MaxAttempts: 1}}
}

func (s *Saga) registerCleanup(workers *conveyor.Workers, c Cleanup) error {
	return conveyor.Register(workers, func(ctx context.Context, _ *conveyor.TypedJob[cleanupArgs]) error {
		sagas, jobs, err := s.Clean(ctx, c)
		if sagas > 0 || jobs > 0 {
			s.logger.Info("cleanup", "sagas", sagas, "jobs", jobs)
		}
		return err
	})
}
