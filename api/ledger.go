package api

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Easlkad/quorum/raft"
	"github.com/Easlkad/settle/fault"
	"github.com/Easlkad/settle/ledger"
	"github.com/Easlkad/settle/payment"
	"github.com/Easlkad/settle/reconcile"
	"github.com/Easlkad/settle/sandbox"
	"github.com/Easlkad/settle/store"
)

// The ledger

type transferView struct {
	ID     string `json:"id"`
	Debit  string `json:"debit"`
	Credit string `json:"credit"`
	Amount uint64 `json:"amount"`
	// Kind is transfer (one step), pending, post or void.
	Kind string `json:"kind"`
	// State is where a pending transfer stands: open, posted or voided.
	State   string `json:"state,omitempty"`
	Pending string `json:"pending_id,omitempty"`
	Note    string `json:"note,omitempty"`
}

type nodeView struct {
	ID raft.ID `json:"id"`
	// Reachable is false when the node did not answer; the rest but the
	// process is then unknown.
	Reachable bool    `json:"reachable"`
	State     string  `json:"state,omitempty"`
	Term      uint64  `json:"term,omitempty"`
	Lead      raft.ID `json:"lead,omitempty"`
	Commit    uint64  `json:"commit,omitempty"`
	Applied   uint64  `json:"applied,omitempty"`
	// Process is what the node's supervisor says, when there is one.
	Process *fault.Process `json:"process,omitempty"`
}

type ledgerView struct {
	Unit string `json:"unit"`
	// Accounts are the session's customer and merchant, and the bank and
	// fee accounts every session shares.
	Accounts []accountView `json:"accounts"`
	// Transfers are the session's latest, newest first.
	Transfers []transferView   `json:"transfers"`
	Totals    reconcile.Totals `json:"totals"`
	Leader    raft.ID          `json:"leader"`
	Term      uint64           `json:"term"`
	Nodes     []nodeView       `json:"nodes"`
	// KillReadyAt is when the leader may be killed again, while every
	// session waits for that.
	KillReadyAt *time.Time `json:"leader_kill_ready_at,omitempty"`
}

const ledgerTransfers = 40

// short drops the session's prefix from its IDs: the session sees its own.
func short(sessionID, id string) string { return strings.TrimPrefix(id, sessionID+":") }

func viewTransfer(sessionID string, t ledger.Transfer) transferView {
	v := transferView{ID: short(sessionID, t.ID), Debit: short(sessionID, t.Debit), Credit: short(sessionID, t.Credit),
		Amount: t.Amount, Kind: "transfer", Pending: short(sessionID, t.PendingID), Note: t.Note}
	switch {
	case t.Flags&ledger.Pending != 0:
		v.Kind, v.State = "pending", t.State.String()
	case t.Flags&ledger.PostPending != 0:
		v.Kind = "post"
	case t.Flags&ledger.VoidPending != 0:
		v.Kind = "void"
	}
	return v
}

func (s *server) ledger(w http.ResponseWriter, r *http.Request) {
	sess := sessionOf(r)
	ctx, cancel := context.WithTimeout(r.Context(), s.sandbox.LedgerTimeout)
	defer cancel()
	lc := s.sandbox.Ledger()
	v := ledgerView{Unit: payment.Unit, Accounts: []accountView{}, Transfers: []transferView{}}

	// The nodes are asked while the books are read: a node that is down
	// should not hold up the rest.
	var wg sync.WaitGroup
	var nodes map[raft.ID]ledger.NodeStatus
	var procs map[raft.ID]fault.Process
	wg.Go(func() { nodes = lc.Nodes(ctx) })
	if s.Faults != nil {
		wg.Go(func() { procs = s.Faults.Processes(ctx) })
	}
	accounts, err := lc.Accounts(ctx, sandbox.CustomerAccount(sess.ID), sandbox.MerchantAccount(sess.ID),
		sandbox.BankAccount, sandbox.FeeAccount)
	var transfers []ledger.Transfer
	var sums ledger.Sums
	if err == nil {
		transfers, err = lc.ListTransfers(ctx, sess.ID+":")
	}
	if err == nil {
		sums, err = lc.Sums(ctx)
	}
	wg.Wait()
	if err != nil {
		s.logger.Warn("ledger view", "err", err)
		writeError(w, errLedgerUnavailable)
		return
	}
	for _, a := range accounts {
		av := viewAccount(a)
		av.Account = short(sess.ID, a.ID)
		v.Accounts = append(v.Accounts, av)
	}
	for _, t := range slices.Backward(transfers) {
		if len(v.Transfers) == ledgerTransfers {
			break
		}
		v.Transfers = append(v.Transfers, viewTransfer(sess.ID, t))
	}
	v.Totals = reconcile.TotalsOf(sums)
	for _, id := range lc.IDs() {
		n := nodeView{ID: id}
		if st, ok := nodes[id]; ok {
			n.Reachable, n.State, n.Term, n.Lead, n.Commit, n.Applied = true, st.State, st.Term, st.Lead, st.Commit, st.Applied
			if st.State == "leader" && st.Term >= v.Term {
				v.Leader, v.Term = id, st.Term
			}
		}
		if p, ok := procs[id]; ok {
			n.Process = &p
		}
		v.Nodes = append(v.Nodes, n)
	}
	if s.Faults != nil {
		if at := s.Faults.ReadyAt(); !at.IsZero() {
			v.KillReadyAt = &at
		}
	}
	writeJSON(w, http.StatusOK, v)
}

// Faults

// killLeader kills the ledger's leader while one of the session's payments
// is under way: once its hold is placed, before it is captured. The payment
// must finish as if nothing happened.
func (s *server) killLeader(w http.ResponseWriter, r *http.Request) {
	body, e := readBody(w, r)
	if e != nil {
		writeError(w, e)
		return
	}
	fields, e := parseObject(body, "payment")
	if e != nil {
		writeError(w, e)
		return
	}
	var id string
	if raw := fields["payment"]; isNull(raw) || json.Unmarshal(raw, &id) != nil || id == "" {
		writeError(w, paramError("invalid_param", "payment", "payment must name a payment of this session that is processing"))
		return
	}
	sess := sessionOf(r)
	if _, err := s.store.Payment(r.Context(), sess.ID, id); errors.Is(err, store.ErrNotFound) {
		writeError(w, errPaymentNotFound)
		return
	} else if err != nil {
		s.internal(w, r, err)
		return
	}
	release, err := s.Faults.Reserve()
	if cd := (*fault.CooldownError)(nil); errors.As(err, &cd) {
		w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(cd.Wait.Seconds()))))
		writeError(w, newError(http.StatusTooManyRequests, typeLimit, "fault_cooldown",
			"someone broke the ledger moments ago; try again in "+cd.Wait.Round(time.Second).String()))
		return
	}
	step, err := s.awaitHold(r.Context(), sess.ID, id)
	if err != nil {
		release()
		if errors.As(err, &e) {
			writeError(w, e)
		} else {
			s.internal(w, r, err)
		}
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	node, term, err := s.Faults.KillLeader(ctx)
	if err != nil {
		release()
		s.logger.Warn("kill ledger leader", "err", err)
		writeError(w, newError(http.StatusConflict, typeConflict, "ledger_recovering",
			"the ledger is still recovering from the last kill; try again in a few seconds"))
		return
	}
	s.logger.Info("ledger leader killed", "node", node, "term", term, "session", sess.ID, "payment", id)
	writeJSON(w, http.StatusOK, map[string]any{"payment": id, "killed_node": node, "term": term, "after_step": step,
		"ready_at": s.Faults.ReadyAt()})
}

var errNotInFlight = newError(http.StatusConflict, typeConflict, "payment_not_in_flight",
	"the payment is not under way: confirm a new one (bank_slow gives the most time) and send this right after")

// awaitHold waits until the payment has placed its hold, and returns its
// last step then. It fails if the payment finishes or is not confirmed in
// time.
func (s *server) awaitHold(ctx context.Context, sessionID, id string) (string, error) {
	deadline := time.Now().Add(s.FaultWait)
	for {
		p, err := s.store.Payment(ctx, sessionID, id)
		if err != nil {
			return "", err
		}
		if p.Status != payment.Processing && p.Status != payment.RequiresConfirmation {
			return "", errNotInFlight
		}
		steps, err := store.Timeline(ctx, s.store.Pool(), id)
		if err != nil {
			return "", err
		}
		if slices.ContainsFunc(steps, func(st store.Step) bool { return st.Step == "hold_placed" }) {
			return steps[len(steps)-1].Step, nil
		}
		if time.Now().After(deadline) {
			return "", errNotInFlight
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}
