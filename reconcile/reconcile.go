// Package reconcile holds settle's books against one another: the payments
// in Postgres, the ledger and the sandbox bank, and the webhook endpoints
// against the sessions. What it can put right without a person it does: a
// hold nothing will post or void any more, a refund the bank made that
// settle never recorded, ledger accounts and endpoints left behind by a
// session that is gone. The rest it reports: money the bank holds that the
// payments disagree with, balances that disagree with the payments, a saga
// that could not undo itself, a ledger whose debits and credits differ.
//
// A run reads the ledger and the endpoints first and Postgres after.
// Sessions are recorded before their accounts and endpoints are made and
// deleted after they are gone, so whatever the first reads find without a
// session in the later ones is left over for good. A payment that changed
// since the run started is left for the next run.
package reconcile

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/Easlkad/conveyor"

	"github.com/Easlkad/settle/bank"
	"github.com/Easlkad/settle/ledger"
	"github.com/Easlkad/settle/payment"
	"github.com/Easlkad/settle/saga"
	"github.com/Easlkad/settle/sandbox"
	"github.com/Easlkad/settle/store"
	"github.com/jackc/pgx/v5"
)

// Finding kinds. The first four are fixed when they can be.
const (
	// An open hold whose payment or refund is over: voided.
	StuckHold = "stuck_hold"
	// The bank refunded but the payment is not refunded: the refund is
	// recorded in the ledger and the payment.
	RefundNotRecorded = "refund_not_recorded"
	// Ledger accounts of a session that is gone: swept back to the bank
	// and purged.
	OrphanAccounts = "orphan_accounts"
	// A webhook endpoint of a session that is gone, or not the one the
	// session uses: deleted.
	OrphanEndpoint = "orphan_endpoint"

	// An open hold that belongs to no payment step settle knows.
	UnknownHold = "unknown_hold"
	// The bank holds a different amount of a payment than its status says.
	BankMismatch = "bank_mismatch"
	// A session's ledger balance differs from what its payments add up to.
	BalanceMismatch = "balance_mismatch"
	// A saga that failed to undo what it did.
	CompensationFailed = "compensation_failed"
	// A payment or refund under way whose saga is over.
	Stalled = "stalled"
	// The ledger's debits and credits differ.
	LedgerUnbalanced = "ledger_unbalanced"
)

// Triggers.
const (
	TriggerSchedule = "schedule"
	TriggerManual   = "manual"
)

// ErrBusy reports a run that did not start because another is under way.
var ErrBusy = errors.New("reconcile: another run is under way")

type Finding struct {
	Kind    string `json:"kind"`
	Session string `json:"session,omitempty"`
	Payment string `json:"payment,omitempty"`
	Detail  string `json:"detail"`
	Fixed   bool   `json:"fixed"`
	// Fix says what was done, or why nothing could be.
	Fix string `json:"fix,omitempty"`
}

// Totals are the ledger's, at the start of the run.
type Totals struct {
	Accounts       int    `json:"accounts"`
	Transfers      int    `json:"transfers"`
	Open           int    `json:"open"`
	DebitsPosted   uint64 `json:"debits_posted"`
	CreditsPosted  uint64 `json:"credits_posted"`
	DebitsPending  uint64 `json:"debits_pending"`
	CreditsPending uint64 `json:"credits_pending"`
	// Sum is credits minus debits over every account, posted: always 0
	// in a ledger that balances.
	Sum int64 `json:"sum"`
}

// TotalsOf shows the ledger's sums.
func TotalsOf(s ledger.Sums) Totals {
	return Totals{Accounts: s.Accounts, Transfers: s.Transfers, Open: s.Open, DebitsPosted: s.DebitsPosted,
		CreditsPosted: s.CreditsPosted, DebitsPending: s.DebitsPending, CreditsPending: s.CreditsPending,
		Sum: int64(s.CreditsPosted) - int64(s.DebitsPosted)}
}

// Checked counts what a run compared.
type Checked struct {
	Sessions       int     `json:"sessions"`
	Payments       int     `json:"payments"`
	BankOperations int     `json:"bank_operations"`
	OpenTransfers  int     `json:"open_transfers"`
	LedgerAccounts int     `json:"ledger_accounts"`
	Endpoints      int     `json:"endpoints"`
	Ledger         *Totals `json:"ledger"`
}

type Report struct {
	ID         int64     `json:"id"`
	Trigger    string    `json:"trigger"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	Checked    Checked   `json:"checked"`
	Findings   []Finding `json:"findings"`
	// Open counts the findings left unfixed.
	Open int `json:"open"`
	// Clean is true when the run finished and nothing is left unfixed.
	Clean bool    `json:"clean"`
	Error *string `json:"error"`
}

func (r *Report) add(f Finding) { r.Findings = append(r.Findings, f) }

// Endpoints is what reconciliation needs of the webhook hub.
type Endpoints interface {
	Endpoints(ctx context.Context) (map[int64]string, error)
	Remove(ctx context.Context, endpointID int64) (bool, error)
	// SessionOf names the session an endpoint URL was made for, if any.
	SessionOf(url string) (string, bool)
}

type Reconciler struct {
	sandbox *sandbox.Manager
	store   *store.Store
	ledger  *ledger.Client
	hooks   Endpoints
	logger  *slog.Logger
	// Keep is how many runs are kept.
	Keep int
}

// New returns a reconciler of the sandbox's books and, unless hooks is nil,
// its webhook endpoints.
func New(sb *sandbox.Manager, hooks Endpoints, logger *slog.Logger) *Reconciler {
	return &Reconciler{sandbox: sb, store: sb.Store(), ledger: sb.Ledger(), hooks: hooks, logger: logger, Keep: 100}
}

// Run reconciles once and stores the report. A run that could not finish
// says why in the report's Error; Run's error is for a report it could not
// store, or ErrBusy.
func (r *Reconciler) Run(ctx context.Context, trigger string) (Report, error) {
	// The transaction only holds the lock: one run at a time, across
	// processes too.
	lock, err := r.store.Pool().Begin(ctx)
	if err != nil {
		return Report{}, err
	}
	defer lock.Rollback(context.Background())
	var mine bool
	if err = lock.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(58201377414)`).Scan(&mine); err != nil {
		return Report{}, err
	}
	if !mine {
		return Report{}, ErrBusy
	}
	rep := Report{Trigger: trigger, Findings: []Finding{}}
	if err = r.store.Pool().QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&rep.StartedAt); err != nil {
		return Report{}, err
	}
	if err := r.check(ctx, &rep); err != nil {
		msg := err.Error()
		rep.Error = &msg
	}
	for _, f := range rep.Findings {
		if !f.Fixed {
			rep.Open++
		}
	}
	rep.Clean = rep.Error == nil && rep.Open == 0
	rep.FinishedAt = time.Now()
	return rep, r.save(ctx, &rep)
}

func (r *Reconciler) save(ctx context.Context, rep *Report) error {
	checked, err := json.Marshal(rep.Checked)
	if err != nil {
		return err
	}
	findings, err := json.Marshal(rep.Findings)
	if err != nil {
		return err
	}
	return r.store.Tx(ctx, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `INSERT INTO settle_reconciliations (trigger, started_at, finished_at, checked, findings, open, error)
			VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id`, rep.Trigger, rep.StartedAt, rep.FinishedAt, checked, findings, rep.Open, rep.Error).Scan(&rep.ID)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `DELETE FROM settle_reconciliations WHERE id <= (SELECT id FROM settle_reconciliations ORDER BY id DESC OFFSET $1 LIMIT 1)`, r.Keep)
		return err
	})
}

// Latest returns the last run's report, store.ErrNotFound if none ran.
func (r *Reconciler) Latest(ctx context.Context) (Report, error) {
	var rep Report
	var checked, findings []byte
	err := r.store.Pool().QueryRow(ctx, `SELECT id, trigger, started_at, finished_at, checked, findings, open, error
		FROM settle_reconciliations ORDER BY id DESC LIMIT 1`).Scan(&rep.ID, &rep.Trigger, &rep.StartedAt, &rep.FinishedAt, &checked, &findings, &rep.Open, &rep.Error)
	if errors.Is(err, pgx.ErrNoRows) {
		return rep, store.ErrNotFound
	}
	if err != nil {
		return rep, err
	}
	if err = json.Unmarshal(checked, &rep.Checked); err != nil {
		return rep, err
	}
	if err = json.Unmarshal(findings, &rep.Findings); err != nil {
		return rep, err
	}
	rep.Clean = rep.Error == nil && rep.Open == 0
	return rep, nil
}

// The scheduled run is a periodic conveyor job.
type runArgs struct{}

func (runArgs) Kind() string { return "settle.reconcile" }

// Register registers the scheduled run on workers.
func (r *Reconciler) Register(workers *conveyor.Workers) error {
	return conveyor.Register(workers, func(ctx context.Context, _ *conveyor.TypedJob[runArgs]) error {
		rep, err := r.Run(ctx, TriggerSchedule)
		if errors.Is(err, ErrBusy) {
			return nil
		}
		if err != nil {
			return err
		}
		if !rep.Clean {
			r.logger.Warn("reconciliation found something", "run", rep.ID, "open", rep.Open, "findings", len(rep.Findings), "error", rep.Error)
		}
		return nil
	})
}

// Periodic is the scheduled run, every spec, on queue.
func Periodic(queue, spec string) conveyor.PeriodicJob {
	return conveyor.PeriodicJob{Name: "settle.reconcile", Spec: spec, Args: runArgs{},
		Options: conveyor.EnqueueOptions{Queue: queue, MaxAttempts: 1}}
}

// The run

// row is a payment with the states of its sagas, "" for none.
type row struct {
	store.Payment
	saga, refundSaga string
}

// over reports whether a saga in state can no longer change anything.
func over(state string) bool {
	switch conveyor.WorkflowState(state) {
	case conveyor.WorkflowCompleted, conveyor.WorkflowCompensated, conveyor.WorkflowCompensationFailed, "":
		return true
	}
	return false
}

func (p *row) refunding() bool { return p.Status == payment.Succeeded && p.RefundRequestedAt != nil }

// moving reports whether a saga may still change the payment.
func (p *row) moving() bool {
	return p.Status == payment.Processing && !over(p.saga) || p.refunding() && !over(p.refundSaga)
}

// banked is what the bank did with one payment.
type banked struct {
	charged  int64 // approved charges
	refunded int64 // approved refunds and reversals
	// refund is the number of an approved refund made under a refund
	// saga, 0 if none.
	refund int
}

func (r *Reconciler) ledgerCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, r.sandbox.LedgerTimeout)
}

func (r *Reconciler) check(ctx context.Context, rep *Report) error {
	lctx, cancel := r.ledgerCtx(ctx)
	defer cancel()
	open, err := r.ledger.OpenTransfers(lctx, "ses_")
	if err != nil {
		return fmt.Errorf("ledger: open transfers: %w", err)
	}
	accounts, err := r.ledger.ListAccounts(lctx, "ses_")
	if err != nil {
		return fmt.Errorf("ledger: accounts: %w", err)
	}
	sums, err := r.ledger.Sums(lctx)
	if err != nil {
		return fmt.Errorf("ledger: totals: %w", err)
	}
	var endpoints map[int64]string
	if r.hooks != nil {
		if endpoints, err = r.hooks.Endpoints(ctx); err != nil {
			return fmt.Errorf("endpoints: %w", err)
		}
	}
	// Postgres is read in one snapshot, so that a payment and its saga's
	// state, and the bank's operations, are seen as they stood together.
	var (
		sessions  []store.Session
		payments  map[string]*row
		bankBooks map[string]*banked
		unknown   []Finding
		ops       int
	)
	err = pgx.BeginTxFunc(ctx, r.store.Pool(), pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		var err error
		if sessions, err = store.AllSessions(ctx, tx); err != nil {
			return err
		}
		if payments, err = readPayments(ctx, tx); err != nil {
			return err
		}
		bankBooks, unknown, ops, err = readBank(ctx, tx, rep.StartedAt, payments)
		return err
	})
	if err != nil {
		return err
	}
	rep.Checked = Checked{Sessions: len(sessions), Payments: len(payments), BankOperations: ops, OpenTransfers: len(open),
		LedgerAccounts: len(accounts), Endpoints: len(endpoints), Ledger: new(TotalsOf(sums))}
	if sums.DebitsPosted != sums.CreditsPosted || sums.DebitsPending != sums.CreditsPending {
		rep.add(Finding{Kind: LedgerUnbalanced, Detail: fmt.Sprintf("posted debits %d, credits %d; pending debits %d, credits %d",
			sums.DebitsPosted, sums.CreditsPosted, sums.DebitsPending, sums.CreditsPending)})
	}
	bySession := map[string]store.Session{}
	for _, s := range sessions {
		bySession[s.ID] = s
	}
	for _, f := range unknown {
		if _, ok := bySession[f.Session]; ok {
			rep.add(f)
		}
	}

	r.holds(ctx, rep, open, bySession, payments)
	r.balances(rep, accounts, sessions, payments)
	for _, p := range payments {
		r.payment(ctx, rep, p, bankBooks[p.ID])
	}
	r.orphanAccounts(ctx, rep, accounts, bySession)
	r.orphanEndpoints(ctx, rep, endpoints, bySession)
	return ctx.Err()
}

// readPayments reads every payment with the states of its sagas.
func readPayments(ctx context.Context, tx pgx.Tx) (map[string]*row, error) {
	ps, err := store.AllPayments(ctx, tx)
	if err != nil {
		return nil, err
	}
	var ids []int64
	for _, p := range ps {
		for _, id := range []*int64{p.WorkflowID, p.RefundWorkflowID} {
			if id != nil {
				ids = append(ids, *id)
			}
		}
	}
	rows, err := tx.Query(ctx, `SELECT id, state FROM conveyor_workflows WHERE id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	states := map[int64]string{}
	var id int64
	var state string
	if _, err = pgx.ForEachRow(rows, []any{&id, &state}, func() error { states[id] = state; return nil }); err != nil {
		return nil, err
	}
	out := make(map[string]*row, len(ps))
	for _, p := range ps {
		rw := &row{Payment: p}
		if p.WorkflowID != nil {
			rw.saga = states[*p.WorkflowID]
		}
		if p.RefundWorkflowID != nil {
			rw.refundSaga = states[*p.RefundWorkflowID]
		}
		out[p.ID] = rw
	}
	return out, nil
}

// readBank reads the sandbox bank's books by payment. Operations of payments
// settle does not know come back as findings.
func readBank(ctx context.Context, tx pgx.Tx, since time.Time, payments map[string]*row) (map[string]*banked, []Finding, int, error) {
	// Operations newer than the run belong to payments read as under way,
	// or not read at all.
	rows, err := tx.Query(ctx, `SELECT id, kind, merchant, coalesce(charge_id, id), amount FROM settle_bank_operations
		WHERE status = 'approved' AND created_at < $1`, since)
	if err != nil {
		return nil, nil, 0, err
	}
	books := map[string]*banked{}
	var unknown []Finding
	var id, kind, merchant, charge string
	var amount int64
	n, err := pgx.ForEachRow(rows, []any{&id, &kind, &merchant, &charge, &amount}, func() error {
		if p := payments[charge]; p == nil || p.SessionID != merchant {
			unknown = append(unknown, Finding{Kind: BankMismatch, Session: merchant, Payment: charge,
				Detail: fmt.Sprintf("the bank has %s %s of %d for a payment this session does not have", kind, id, amount)})
			return nil
		}
		b := books[charge]
		if b == nil {
			b = &banked{}
			books[charge] = b
		}
		if kind == bank.Charge {
			b.charged += amount
			return nil
		}
		b.refunded += amount
		if n, err := strconv.Atoi(strings.TrimPrefix(id, charge+":refund")); err == nil && n > 0 {
			b.refund = n
		}
		return nil
	})
	return books, unknown, int(n.RowsAffected()), err
}

// holds voids the open holds whose payment or refund is over: nothing
// will post or void them any more. They are voided under the ID the saga
// voids them with, so a saga step that runs again finds the void done.
func (r *Reconciler) holds(ctx context.Context, rep *Report, open []ledger.Transfer, sessions map[string]store.Session, payments map[string]*row) {
	for _, t := range open {
		parts := strings.SplitN(t.ID, ":", 3)
		unknown := Finding{Kind: UnknownHold, Detail: fmt.Sprintf("%s holds %d of %s open, and no payment step accounts for it", t.ID, t.Amount, t.Debit)}
		if len(parts) != 3 {
			rep.add(unknown)
			continue
		}
		sid, pid, suffix := parts[0], parts[1], parts[2]
		unknown.Session, unknown.Payment = sid, pid
		ref := saga.Ref{Session: sid, Payment: pid}
		if _, ok := sessions[sid]; !ok {
			r.void(ctx, rep, t, voidID(t.ID), unknown, "its session is gone")
			continue
		}
		p := payments[pid]
		if p == nil || p.SessionID != sid {
			rep.add(unknown)
			continue
		}
		n, isRefund := refundHold(suffix)
		// A hold read open may have been posted or voided by the time its
		// payment was read; voiding it then finds it settled, and nothing
		// is reported.
		switch {
		case suffix == "hold" && (p.Status == payment.Processing || !over(p.saga)):
			// Under way, or stalled and reported as such.
		case suffix == "hold" && p.Status != payment.RequiresConfirmation:
			r.void(ctx, rep, t, ref.TransferID("void"), unknown, "the payment is "+string(p.Status)+" and its saga is over")
		case isRefund && n == p.Refunds && p.refunding() && !over(p.refundSaga):
		case isRefund && n <= p.Refunds:
			ref.Refund = n
			r.void(ctx, rep, t, ref.RefundTransferID("void"), unknown, "refund "+strconv.Itoa(n)+" of the payment is over")
		default:
			rep.add(unknown)
		}
	}
}

// refundHold parses "r<N>hold".
func refundHold(suffix string) (int, bool) {
	digits, ok := strings.CutSuffix(strings.TrimPrefix(suffix, "r"), "hold")
	if !ok || !strings.HasPrefix(suffix, "r") {
		return 0, false
	}
	n, err := strconv.Atoi(digits)
	return n, err == nil && n > 0
}

// voidID names the void of a hold of a session that is gone.
func voidID(holdID string) string {
	if base, ok := strings.CutSuffix(holdID, "hold"); ok {
		return base + "void"
	}
	return holdID + ":void"
}

func (r *Reconciler) void(ctx context.Context, rep *Report, t ledger.Transfer, id string, f Finding, why string) {
	f.Kind = StuckHold
	f.Detail = fmt.Sprintf("%s holds %d of %s open, but %s", t.ID, t.Amount, t.Debit, why)
	lctx, cancel := r.ledgerCtx(ctx)
	defer cancel()
	_, err := r.ledger.Write(lctx, ledger.Void(id, t.ID, "released by reconciliation"))
	code, refused := ledger.Refused(err)
	switch {
	case err == nil:
		f.Fixed, f.Fix = true, "voided as "+id
	case refused && (code == ledger.PendingNotFound || code == ledger.AlreadyVoided || code == ledger.AlreadyPosted):
		// Settled since it was read.
		return
	default:
		f.Fix = "void failed: " + err.Error()
	}
	rep.add(f)
}

// payment checks one payment against its saga and the bank.
func (r *Reconciler) payment(ctx context.Context, rep *Report, p *row, b *banked) {
	f := Finding{Session: p.SessionID, Payment: p.ID}
	for _, s := range []struct{ name, state string }{{"payment", p.saga}, {"refund", p.refundSaga}} {
		if s.state == string(conveyor.WorkflowCompensationFailed) {
			f.Kind, f.Detail = CompensationFailed, "the "+s.name+" saga could not undo what it did; its errors say why"
			rep.add(f)
		}
	}
	if b == nil {
		b = &banked{}
	}
	if p.Status == payment.Succeeded && b.refund > 0 && (!p.refunding() || over(p.refundSaga)) {
		r.finishRefund(ctx, rep, p, b.refund)
		return
	}
	if p.Status == payment.Processing && over(p.saga) || p.refunding() && over(p.refundSaga) {
		f.Kind, f.Detail = Stalled, "the payment is "+string(p.Status)+" with a refund under way, but its saga is over"
		if p.Status == payment.Processing {
			f.Detail = "the payment is processing, but its saga is over"
		}
		rep.add(f)
		return
	}
	if p.moving() || p.refunding() || p.Status == payment.Processing || !p.UpdatedAt.Before(rep.StartedAt) {
		return
	}
	var want int64
	if p.Status == payment.Succeeded {
		want = p.Amount
	}
	if got := b.charged - b.refunded; got != want {
		f.Kind, f.Detail = BankMismatch, fmt.Sprintf("the bank holds %d of the payment, but it is %s and should hold %d", got, p.Status, want)
		rep.add(f)
	}
}

var errMoved = errors.New("the payment moved on")

// finishRefund records a refund the bank made: in the ledger, the money
// goes from the merchant back to the customer, and the payment turns
// refunded. If the refund's hold is still open it is posted, as the saga
// would have; otherwise the merchant pays directly. The customer's credit
// is the saga's own transfer, so one that went through before is not
// repeated.
func (r *Reconciler) finishRefund(ctx context.Context, rep *Report, p *row, n int) {
	f := Finding{Kind: RefundNotRecorded, Session: p.SessionID, Payment: p.ID,
		Detail: fmt.Sprintf("the bank made refund %d of %d, but the payment is still succeeded", n, p.Amount)}
	ref := saga.Ref{Session: p.SessionID, Payment: p.ID, Amount: p.Amount, Refund: n}
	err := r.store.Tx(ctx, func(tx pgx.Tx) error {
		cur, err := store.LockPayment(ctx, tx, p.SessionID, p.ID)
		if err != nil {
			return err
		}
		if cur.Status != payment.Succeeded || cur.RefundRequestedAt != nil && !p.refunding() {
			return errMoved
		}
		if err = r.recordRefund(ctx, ref); err != nil {
			return err
		}
		if err = store.PrepareLateRefund(ctx, tx, p.ID); err != nil {
			return err
		}
		if err = store.AddStep(ctx, tx, p.ID, payment.Succeeded, "refund_reconciled", "bank refund "+strconv.Itoa(n)+" found by reconciliation"); err != nil {
			return err
		}
		_, err = r.store.Transition(ctx, tx, p.ID, payment.Succeeded, payment.Refunded, "refunded", "by reconciliation", nil)
		return err
	})
	switch code, refused := ledger.Refused(err); {
	case err == nil:
		f.Fixed, f.Fix = true, "recorded the refund in the ledger and the payment"
	case errors.Is(err, errMoved) || errors.Is(err, store.ErrStaleStatus):
		return
	case refused && code == ledger.ExceedsCredits:
		f.Fix = "the merchant's balance cannot pay the refund back"
	default:
		f.Fix = "could not record the refund: " + err.Error()
	}
	rep.add(f)
}

func (r *Reconciler) recordRefund(ctx context.Context, ref saga.Ref) error {
	lctx, cancel := r.ledgerCtx(ctx)
	defer cancel()
	hold, credit := ref.RefundTransferID("hold"), ref.RefundTransferID("credit")
	ts, err := r.ledger.Transfers(lctx, hold, credit)
	if err != nil {
		return err
	}
	open := false
	for _, t := range ts {
		switch {
		case t.ID == credit:
			return nil
		case t.ID == hold:
			open = t.State == ledger.Open
		}
	}
	pay := ledger.NewTransfer(ref.RefundTransferID("settle"), sandbox.MerchantAccount(ref.Session), sandbox.BankAccount,
		uint64(ref.Amount), 0, "refund of "+ref.Payment+", by reconciliation")
	if open {
		pay = ledger.Post(ref.RefundTransferID("post"), hold, "refund, by reconciliation")
	}
	_, err = r.ledger.Write(lctx, pay, ledger.NewTransfer(credit, sandbox.BankAccount, sandbox.CustomerAccount(ref.Session),
		uint64(ref.Amount), 0, "refund of "+ref.Payment))
	return err
}

// balances holds every session's posted balances against its payments.
// Sessions with a payment that moved since the run started, or may move,
// wait for a later run.
func (r *Reconciler) balances(rep *Report, accounts []ledger.Account, sessions []store.Session, payments map[string]*row) {
	byID := map[string]ledger.Account{}
	for _, a := range accounts {
		byID[a.ID] = a
	}
	type books struct {
		customer, merchant int64
		settled            bool
		// An account may be missing from the ledger's answer only if the
		// session was still opening when it was read.
		mayLack bool
	}
	want := map[string]*books{}
	for _, s := range sessions {
		if s.State == store.SessionActive && s.CreatedAt.Before(rep.StartedAt) {
			want[s.ID] = &books{customer: s.Funds, merchant: s.MerchantFunds, settled: true,
				mayLack: s.CreatedAt.After(rep.StartedAt.Add(-r.sandbox.Grace))}
		}
	}
	for _, p := range payments {
		b := want[p.SessionID]
		if b == nil {
			continue
		}
		if p.Status == payment.Processing || p.refunding() || !p.UpdatedAt.Before(rep.StartedAt) {
			b.settled = false
		}
		fee := payment.Fee(p.Amount)
		switch p.Status {
		case payment.Succeeded:
			b.customer -= p.Amount
			b.merchant += p.Amount - fee
		case payment.Refunded:
			b.merchant -= fee
		}
	}
	for id, b := range want {
		if !b.settled {
			continue
		}
		for _, acc := range []struct {
			id   string
			want int64
		}{{sandbox.CustomerAccount(id), b.customer}, {sandbox.MerchantAccount(id), b.merchant}} {
			a, ok := byID[acc.id]
			switch got := ledger.Balance(a); {
			case !ok && !b.mayLack:
				rep.add(Finding{Kind: BalanceMismatch, Session: id, Detail: acc.id + " is missing from the ledger"})
			case ok && got != acc.want:
				rep.add(Finding{Kind: BalanceMismatch, Session: id,
					Detail: fmt.Sprintf("%s has %d in the ledger, but its payments add up to %d", acc.id, got, acc.want)})
			}
		}
	}
}

// orphanAccounts sweeps and purges the accounts of sessions that are gone.
func (r *Reconciler) orphanAccounts(ctx context.Context, rep *Report, accounts []ledger.Account, sessions map[string]store.Session) {
	seen := map[string]bool{}
	for _, a := range accounts {
		sid, _, _ := strings.Cut(a.ID, ":")
		if _, ok := sessions[sid]; ok || seen[sid] {
			continue
		}
		seen[sid] = true
		f := Finding{Kind: OrphanAccounts, Session: sid, Detail: "ledger accounts of a session that is gone"}
		lctx, cancel := r.ledgerCtx(ctx)
		left, err := r.ledger.ListAccounts(lctx, sid+":")
		cancel()
		if err == nil && len(left) == 0 {
			// The session's own close purged them meanwhile.
			continue
		}
		if err == nil {
			err = r.sandbox.Purge(ctx, sid)
		}
		if err != nil {
			f.Fix = "purge failed: " + err.Error()
		} else {
			f.Fixed, f.Fix = true, "swept back to the bank and purged"
		}
		rep.add(f)
	}
}

// orphanEndpoints deletes the endpoints of sessions that are gone, and
// any a session made but does not use.
func (r *Reconciler) orphanEndpoints(ctx context.Context, rep *Report, endpoints map[int64]string, sessions map[string]store.Session) {
	if r.hooks == nil {
		return
	}
	for id, url := range endpoints {
		sid, ours := r.hooks.SessionOf(url)
		if !ours {
			continue
		}
		s, ok := sessions[sid]
		switch {
		case !ok:
		case s.WebhookEndpointID != nil && *s.WebhookEndpointID != id:
		case s.WebhookEndpointID == nil && s.State != store.SessionOpening:
		default:
			continue
		}
		f := Finding{Kind: OrphanEndpoint, Session: sid, Detail: fmt.Sprintf("webhook endpoint %d is not its session's", id)}
		removed, err := r.hooks.Remove(ctx, id)
		switch {
		case err != nil:
			f.Fix = "delete failed: " + err.Error()
		case !removed:
			continue
		default:
			f.Fixed, f.Fix = true, "deleted"
		}
		rep.add(f)
	}
}
