// Package saga carries confirmed payments and requested refunds through the
// ledger and the bank, as conveyor workflows.
//
// A payment is a sequence of steps, each with what undoes it:
//
//	open     saga started                 ← fail: mark the payment failed
//	hold     customer → bank, pending     ← release: void the hold
//	charge   the bank charges the card    ← reverse: the bank gives it back
//	capture  post the hold; bank → merchant, bank → fees; succeeded
//
// A refund is the same shape:
//
//	open     refund started               ← abort: the refund failed
//	hold     merchant → bank, pending     ← release: void the hold
//	bank     the bank refunds the charge
//	complete post the hold; bank → customer; refunded
//
// The bank's refund cannot be undone: from there the refund only goes
// forward, and complete retries until it is done.
//
// conveyor runs each step at least once, so every step is idempotent: ledger
// writes name their transfers by the payment, the bank operations by the
// payment, and status changes check the status they start from. A step that
// crashes, before or after its effects, is simply run again. An outcome no
// retry can change, a declined card or a balance too low, ends the step
// with conveyor.Permanent: the workflow then runs the compensations of the
// steps done, in reverse, and the payment fails with every hold released.
package saga

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/Easlkad/conveyor"

	"github.com/Easlkad/settle/bank"
	"github.com/Easlkad/settle/ledger"
	"github.com/Easlkad/settle/payment"
	"github.com/Easlkad/settle/sandbox"
	"github.com/Easlkad/settle/store"
	"github.com/jackc/pgx/v5"
)

// Queue is the conveyor queue the steps run on.
const Queue = "settle"

// Failure codes a payment or a refund can end with, besides the bank's
// decline codes.
const (
	// The ledger refused the hold: the customer's play money ran out.
	FailInsufficientFunds = "insufficient_funds"
	// The merchant's balance cannot pay the refund.
	FailMerchantBalance = "insufficient_merchant_balance"
	// Something no retry fixed: see the workflow's errors.
	FailProcessing = "processing_error"
)

// Ref is what every step of a payment's saga is given.
type Ref struct {
	Payment  string `json:"payment"`
	Session  string `json:"session"`
	Amount   int64  `json:"amount"`
	Scenario string `json:"scenario"`
	// Refund numbers the refund, for a refund's steps.
	Refund int `json:"refund,omitempty"`
}

func (r Ref) ref() Ref { return r }

// TransferID names a ledger transfer of the payment. Transfer IDs start
// with the session's ID, so closing the session purges them with its
// accounts.
func (r Ref) TransferID(suffix string) string { return r.Session + ":" + r.Payment + ":" + suffix }

// RefundTransferID names a ledger transfer of this refund: a refund that failed
// leaves its transfers behind, and the next one needs IDs of its own.
func (r Ref) RefundTransferID(suffix string) string {
	return r.TransferID("r" + strconv.Itoa(r.Refund) + suffix)
}

// BankRefundID names this refund at the bank.
func (r Ref) BankRefundID() string { return r.Payment + ":refund" + strconv.Itoa(r.Refund) }

// Job kinds, one per step and compensation.
type (
	payOpen     struct{ Ref }
	payHold     struct{ Ref }
	payCharge   struct{ Ref }
	payCapture  struct{ Ref }
	payFail     struct{ Ref }
	payRelease  struct{ Ref }
	payReverse  struct{ Ref }
	refOpen     struct{ Ref }
	refHold     struct{ Ref }
	refBank     struct{ Ref }
	refComplete struct{ Ref }
	refAbort    struct{ Ref }
	refRelease  struct{ Ref }
	stepArgs    interface {
		conveyor.Args
		ref() Ref
	}
)

func (payOpen) Kind() string     { return "settle.payment.open" }
func (payHold) Kind() string     { return "settle.payment.hold" }
func (payCharge) Kind() string   { return "settle.payment.charge" }
func (payCapture) Kind() string  { return "settle.payment.capture" }
func (payFail) Kind() string     { return "settle.payment.fail" }
func (payRelease) Kind() string  { return "settle.payment.release" }
func (payReverse) Kind() string  { return "settle.payment.reverse" }
func (refOpen) Kind() string     { return "settle.refund.open" }
func (refHold) Kind() string     { return "settle.refund.hold" }
func (refBank) Kind() string     { return "settle.refund.bank" }
func (refComplete) Kind() string { return "settle.refund.complete" }
func (refAbort) Kind() string    { return "settle.refund.abort" }
func (refRelease) Kind() string  { return "settle.refund.release" }

// Config tunes the saga.
type Config struct {
	// LedgerTimeout bounds each ledger call.
	LedgerTimeout time.Duration
	// MaxAttempts is how often a step is tried before the saga gives up on
	// it. Steps fail only while the ledger, the bank or the database is
	// out of reach, so this is generous.
	MaxAttempts int
	// Crash, if set, is called at named points of every step of a payment:
	// "<kind>:before", "<kind>:after" and, between a ledger write and the
	// status change that follows, "<kind>:ledger". An error it returns ends
	// the attempt there, as a crash would. For tests.
	Crash func(point, payment string) error
	// Cleanup is what the scheduled cleanup removes.
	Cleanup Cleanup
}

var DefaultConfig = Config{LedgerTimeout: 10 * time.Second, MaxAttempts: 200, Cleanup: DefaultCleanup}

// Saga starts workflows and runs their steps.
type Saga struct {
	Config
	conveyor *conveyor.Client
	store    *store.Store
	ledger   *ledger.Client
	bank     *bank.Client
	logger   *slog.Logger
}

// New returns a saga that starts its workflows with c, which need not run
// any worker. Register its steps on the Workers of the clients that do.
func New(c *conveyor.Client, st *store.Store, lc *ledger.Client, bc *bank.Client, cfg Config, logger *slog.Logger) *Saga {
	return &Saga{Config: cfg, conveyor: c, store: st, ledger: lc, bank: bc, logger: logger}
}

func (s *Saga) options() conveyor.EnqueueOptions {
	return conveyor.EnqueueOptions{Queue: Queue, MaxAttempts: s.MaxAttempts}
}

func ref(p store.Payment) Ref {
	return Ref{Payment: p.ID, Session: p.SessionID, Amount: p.Amount, Scenario: p.Scenario, Refund: p.Refunds}
}

// StartPayment starts a confirmed payment's saga in the transaction that
// confirms it.
func (s *Saga) StartPayment(ctx context.Context, tx pgx.Tx, p store.Payment) error {
	r, o := ref(p), s.options()
	w, err := s.conveyor.StartWorkflowTx(ctx, tx, "payment "+p.ID, conveyor.Sequence(
		conveyor.WorkflowStep{Name: "open", Args: payOpen{r}, Compensation: payFail{r}, Options: o},
		conveyor.WorkflowStep{Name: "hold", Args: payHold{r}, Compensation: payRelease{r}, Options: o},
		conveyor.WorkflowStep{Name: "charge", Args: payCharge{r}, Compensation: payReverse{r}, Options: o},
		conveyor.WorkflowStep{Name: "capture", Args: payCapture{r}, Options: o},
	))
	if err != nil {
		return err
	}
	return store.SetWorkflow(ctx, tx, p.ID, w.ID, false)
}

// StartRefund starts a requested refund's saga in the transaction that
// requests it.
func (s *Saga) StartRefund(ctx context.Context, tx pgx.Tx, p store.Payment) error {
	r, o := ref(p), s.options()
	w, err := s.conveyor.StartWorkflowTx(ctx, tx, "refund "+p.ID, conveyor.Sequence(
		conveyor.WorkflowStep{Name: "open", Args: refOpen{r}, Compensation: refAbort{r}, Options: o},
		conveyor.WorkflowStep{Name: "hold", Args: refHold{r}, Compensation: refRelease{r}, Options: o},
		conveyor.WorkflowStep{Name: "bank", Args: refBank{r}, Options: o},
		conveyor.WorkflowStep{Name: "complete", Args: refComplete{r}, Options: o},
	))
	if err != nil {
		return err
	}
	return store.SetWorkflow(ctx, tx, p.ID, w.ID, true)
}

// Register registers every step, and the scheduled cleanup, on workers.
func (s *Saga) Register(workers *conveyor.Workers) error {
	return errors.Join(
		register[payOpen](s, workers, s.payOpen),
		register[payHold](s, workers, s.payHold),
		register[payCharge](s, workers, s.payCharge),
		register[payCapture](s, workers, s.payCapture),
		register[payFail](s, workers, s.payFail),
		register[payRelease](s, workers, s.payRelease),
		register[payReverse](s, workers, s.payReverse),
		register[refOpen](s, workers, s.refOpen),
		register[refHold](s, workers, s.refHold),
		register[refBank](s, workers, s.refBank),
		register[refComplete](s, workers, s.refComplete),
		register[refAbort](s, workers, s.refAbort),
		register[refRelease](s, workers, s.refRelease),
		s.registerCleanup(workers, s.Cleanup),
	)
}

// attempt is one run of a step.
type attempt struct {
	Ref
	kind string
	n    int
}

func (a attempt) String() string { return "attempt " + strconv.Itoa(a.n) }

func register[T stepArgs](s *Saga, workers *conveyor.Workers, fn func(context.Context, attempt) error) error {
	return conveyor.Register(workers, func(ctx context.Context, j *conveyor.TypedJob[T]) error {
		a := attempt{Ref: j.Args.ref(), kind: j.Kind, n: j.Attempt}
		if err := s.crash(a, "before"); err != nil {
			return err
		}
		if err := fn(ctx, a); err != nil {
			if conveyor.IsPermanent(err) {
				s.logger.Info("saga step failed for good", "step", a.kind, "payment", a.Payment, "err", err)
			} else {
				s.logger.Warn("saga step will be retried", "step", a.kind, "payment", a.Payment, "attempt", a.n, "err", err)
			}
			return err
		}
		return s.crash(a, "after")
	})
}

func (s *Saga) crash(a attempt, point string) error {
	if s.Crash == nil {
		return nil
	}
	if err := s.Crash(a.kind+":"+point, a.Payment); err != nil {
		return fmt.Errorf("crash at %s:%s: %w", a.kind, point, err)
	}
	return nil
}

// step records a step in the payment's timeline.
func (s *Saga) step(ctx context.Context, a attempt, status payment.Status, name, detail string) error {
	return store.AddStep(ctx, s.store.Pool(), a.Payment, status, name, detail)
}

// write applies a ledger batch. Its error is a *ledger.RefusedError when
// nothing took effect; any other error leaves the outcome unknown, and the
// step's retry sends the same batch.
func (s *Saga) write(ctx context.Context, events ...ledger.Event) error {
	ctx, cancel := context.WithTimeout(ctx, s.LedgerTimeout)
	defer cancel()
	_, err := s.ledger.Write(ctx, events...)
	return err
}

// void releases a pending transfer under voidID if it is still open. A
// hold that never was, or was voided already, is fine; one that was posted
// is not, and that error is permanent.
func (s *Saga) void(ctx context.Context, voidID, holdID string) (bool, error) {
	err := s.write(ctx, ledger.Void(voidID, holdID, "saga compensation"))
	code, refused := ledger.Refused(err)
	switch {
	case !refused:
		return err == nil, err
	case code == ledger.PendingNotFound || code == ledger.AlreadyVoided:
		return false, nil
	}
	return false, conveyor.Permanent(fmt.Errorf("void %s: %w", holdID, err))
}

// Payment steps

func (s *Saga) payOpen(ctx context.Context, a attempt) error {
	return s.step(ctx, a, payment.Processing, "saga_started", a.String())
}

func (s *Saga) payHold(ctx context.Context, a attempt) error {
	err := s.write(ctx, ledger.NewTransfer(a.TransferID("hold"), sandbox.CustomerAccount(a.Session), sandbox.BankAccount,
		uint64(a.Amount), ledger.Pending, "payment "+a.Payment))
	if code, refused := ledger.Refused(err); refused {
		failure := FailProcessing
		if code == ledger.ExceedsCredits {
			failure = FailInsufficientFunds
		}
		return s.fail(ctx, a, failure, "hold_refused", "ledger: "+code.String())
	}
	if err != nil {
		return err
	}
	return s.step(ctx, a, payment.Processing, "hold_placed", a.String())
}

// fail records why the payment is failing and ends the step for good; the
// compensations run next.
func (s *Saga) fail(ctx context.Context, a attempt, code, step, detail string) error {
	if err := store.SetFailureCode(ctx, s.store.Pool(), a.Payment, code); err != nil {
		return err
	}
	if err := s.step(ctx, a, payment.Processing, step, detail); err != nil {
		return err
	}
	return conveyor.Permanent(fmt.Errorf("%s: %s", step, detail))
}

// bankCall makes a bank request. If no answer comes it asks the bank what
// it has under the reference: an answer there is definite. If the bank has
// nothing, the request never arrived, and the step's retry sends it again.
func (s *Saga) bankCall(ctx context.Context, a attempt, status payment.Status, kind, id string, call func() (bank.Operation, error)) (bank.Operation, error) {
	op, err := call()
	if err == nil || errors.Is(err, bank.ErrConflict) {
		return op, err
	}
	if err := s.step(ctx, a, status, "bank_no_answer", a.String()); err != nil {
		return op, err
	}
	op, err = s.bank.Lookup(ctx, kind, id)
	if errors.Is(err, bank.ErrNotFound) {
		if err := s.step(ctx, a, status, "bank_status_checked", "not received"); err != nil {
			return op, err
		}
		return op, fmt.Errorf("bank has no %s %s yet", kind, id)
	}
	if err != nil {
		return op, err
	}
	return op, s.step(ctx, a, status, "bank_status_checked", op.Status)
}

func (s *Saga) payCharge(ctx context.Context, a attempt) error {
	req := bank.ChargeRequest{ID: a.Payment, Merchant: a.Session, Amount: a.Amount, Scenario: a.Scenario}
	op, err := s.bankCall(ctx, a, payment.Processing, bank.Charge, a.Payment, func() (bank.Operation, error) { return s.bank.Charge(ctx, req) })
	if errors.Is(err, bank.ErrConflict) {
		return conveyor.Permanent(err)
	}
	if err != nil {
		return err
	}
	if op.Status != bank.Approved {
		code := FailProcessing
		if op.DeclineCode != nil {
			code = *op.DeclineCode
		}
		return s.fail(ctx, a, code, "bank_declined", code)
	}
	return s.step(ctx, a, payment.Processing, "bank_approved", a.String())
}

func (s *Saga) payCapture(ctx context.Context, a attempt) error {
	fee := payment.Fee(a.Amount)
	events := []ledger.Event{
		ledger.Post(a.TransferID("post"), a.TransferID("hold"), "capture"),
		ledger.NewTransfer(a.TransferID("net"), sandbox.BankAccount, sandbox.MerchantAccount(a.Session), uint64(a.Amount-fee), 0, "payment "+a.Payment),
	}
	if fee > 0 {
		events = append(events, ledger.NewTransfer(a.TransferID("fee"), sandbox.BankAccount, sandbox.FeeAccount, uint64(fee), 0, "fee on "+a.Payment))
	}
	if err := s.write(ctx, events...); err != nil {
		if _, refused := ledger.Refused(err); refused {
			// The hold is gone: undo the charge.
			return conveyor.Permanent(err)
		}
		return err
	}
	if err := s.crash(a, "ledger"); err != nil {
		return err
	}
	return s.store.Tx(ctx, func(tx pgx.Tx) error {
		_, err := s.store.Transition(ctx, tx, a.Payment, payment.Processing, payment.Succeeded, "captured",
			"fee "+strconv.FormatInt(fee, 10), nil)
		if errors.Is(err, store.ErrStaleStatus) {
			return s.already(ctx, tx, a, payment.Succeeded)
		}
		return err
	})
}

// already accepts a status change an earlier attempt made.
func (s *Saga) already(ctx context.Context, tx pgx.Tx, a attempt, want payment.Status) error {
	p, err := store.PaymentByID(ctx, tx, a.Payment)
	if err != nil {
		return err
	}
	if p.Status != want {
		return conveyor.Permanent(fmt.Errorf("payment %s is %s, not %s", a.Payment, p.Status, want))
	}
	return nil
}

func (s *Saga) payRelease(ctx context.Context, a attempt) error {
	if voided, err := s.void(ctx, a.TransferID("void"), a.TransferID("hold")); err != nil || !voided {
		return err
	}
	return s.step(ctx, a, payment.Processing, "hold_released", a.String())
}

func (s *Saga) payReverse(ctx context.Context, a attempt) error {
	id := a.Payment + ":reversal"
	req := bank.RefundRequest{ID: id, ChargeID: a.Payment, Merchant: a.Session, Amount: a.Amount}
	op, err := s.bankCall(ctx, a, payment.Processing, bank.Refund, id, func() (bank.Operation, error) { return s.bank.Refund(ctx, req) })
	if err != nil {
		return err
	}
	if op.Status != bank.Approved {
		return conveyor.Permanent(fmt.Errorf("bank declined the reversal: %v", op.DeclineCode))
	}
	return s.step(ctx, a, payment.Processing, "bank_reversed", a.String())
}

// payFail runs last of the compensations. It voids the hold once more, for
// a hold step that gave up after its write took effect, and marks the
// payment failed.
func (s *Saga) payFail(ctx context.Context, a attempt) error {
	if _, err := s.void(ctx, a.TransferID("void"), a.TransferID("hold")); err != nil {
		return err
	}
	return s.store.Tx(ctx, func(tx pgx.Tx) error {
		p, err := store.PaymentByID(ctx, tx, a.Payment)
		if err != nil {
			return err
		}
		if p.Status == payment.Failed {
			return nil
		}
		code := FailProcessing
		if p.FailureCode != nil {
			code = *p.FailureCode
		}
		_, err = s.store.Transition(ctx, tx, a.Payment, payment.Processing, payment.Failed, "failed", code, &code)
		if errors.Is(err, store.ErrStaleStatus) {
			return s.already(ctx, tx, a, payment.Failed)
		}
		return err
	})
}

// Refund steps

func (s *Saga) refOpen(ctx context.Context, a attempt) error {
	return s.step(ctx, a, payment.Succeeded, "refund_started", a.String())
}

func (s *Saga) refHold(ctx context.Context, a attempt) error {
	err := s.write(ctx, ledger.NewTransfer(a.RefundTransferID("hold"), sandbox.MerchantAccount(a.Session), sandbox.BankAccount,
		uint64(a.Amount), ledger.Pending, "refund of "+a.Payment))
	if code, refused := ledger.Refused(err); refused {
		failure := FailProcessing
		if code == ledger.ExceedsCredits {
			failure = FailMerchantBalance
		}
		return s.refundFail(ctx, a, failure, "refund_hold_refused", "ledger: "+code.String())
	}
	if err != nil {
		return err
	}
	return s.step(ctx, a, payment.Succeeded, "refund_hold_placed", a.String())
}

func (s *Saga) refundFail(ctx context.Context, a attempt, code, step, detail string) error {
	if err := store.SetRefundFailureCode(ctx, s.store.Pool(), a.Payment, code); err != nil {
		return err
	}
	if err := s.step(ctx, a, payment.Succeeded, step, detail); err != nil {
		return err
	}
	return conveyor.Permanent(fmt.Errorf("%s: %s", step, detail))
}

func (s *Saga) refBank(ctx context.Context, a attempt) error {
	id := a.BankRefundID()
	req := bank.RefundRequest{ID: id, ChargeID: a.Payment, Merchant: a.Session, Amount: a.Amount}
	op, err := s.bankCall(ctx, a, payment.Succeeded, bank.Refund, id, func() (bank.Operation, error) { return s.bank.Refund(ctx, req) })
	if errors.Is(err, bank.ErrConflict) {
		return conveyor.Permanent(err)
	}
	if err != nil {
		return err
	}
	if op.Status != bank.Approved {
		code := FailProcessing
		if op.DeclineCode != nil {
			code = *op.DeclineCode
		}
		return s.refundFail(ctx, a, code, "bank_refund_declined", code)
	}
	return s.step(ctx, a, payment.Succeeded, "bank_refunded", a.String())
}

func (s *Saga) refComplete(ctx context.Context, a attempt) error {
	err := s.write(ctx,
		ledger.Post(a.RefundTransferID("post"), a.RefundTransferID("hold"), "refund"),
		ledger.NewTransfer(a.RefundTransferID("credit"), sandbox.BankAccount, sandbox.CustomerAccount(a.Session), uint64(a.Amount), 0, "refund of "+a.Payment))
	if err != nil {
		// Even a refusal is retried: the bank has refunded, and the
		// customer must get the money back here too.
		return err
	}
	if err := s.crash(a, "ledger"); err != nil {
		return err
	}
	return s.store.Tx(ctx, func(tx pgx.Tx) error {
		_, err := s.store.Transition(ctx, tx, a.Payment, payment.Succeeded, payment.Refunded, "refunded", "", nil)
		if errors.Is(err, store.ErrStaleStatus) {
			return s.already(ctx, tx, a, payment.Refunded)
		}
		return err
	})
}

func (s *Saga) refRelease(ctx context.Context, a attempt) error {
	if voided, err := s.void(ctx, a.RefundTransferID("void"), a.RefundTransferID("hold")); err != nil || !voided {
		return err
	}
	return s.step(ctx, a, payment.Succeeded, "refund_hold_released", a.String())
}

// refAbort runs last of the compensations: it voids the hold once more and
// ends the refund as failed. The payment stays succeeded.
func (s *Saga) refAbort(ctx context.Context, a attempt) error {
	if _, err := s.void(ctx, a.RefundTransferID("void"), a.RefundTransferID("hold")); err != nil {
		return err
	}
	return s.store.Tx(ctx, func(tx pgx.Tx) error {
		_, err := s.store.EndFailedRefund(ctx, tx, a.Payment, FailProcessing)
		return err
	})
}
