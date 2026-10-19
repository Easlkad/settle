// Package ledger is settle's client for its ledger: quorum's double-entry
// ledger replicated on a Raft cluster of its own. Balances live only there.
//
// Writes are batches applied atomically. Every account and transfer is named
// by an ID settle chooses, so a write whose outcome is unknown, because the
// context ended or settle crashed, is sent again under the same IDs: what
// already took effect answers Exists and changes nothing.
package ledger

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/Easlkad/quorum/cluster"
	qledger "github.com/Easlkad/quorum/ledger"
	"github.com/Easlkad/quorum/raft"
)

// The ledger's types, so that settle needs one import.
type (
	Account       = qledger.Account
	AccountFlags  = qledger.AccountFlags
	Transfer      = qledger.Transfer
	TransferFlags = qledger.TransferFlags
	Event         = qledger.Event
	Code          = qledger.Code
	Query         = qledger.Query
	Answer        = qledger.Answer
	Sums          = qledger.Sums
	State         = qledger.State
)

const (
	DebitsMustNotExceedCredits = qledger.DebitsMustNotExceedCredits
	CreditsMustNotExceedDebits = qledger.CreditsMustNotExceedDebits
	Pending                    = qledger.Pending
	PostPending                = qledger.PostPending
	VoidPending                = qledger.VoidPending

	// Where a pending transfer stands.
	Open   = qledger.Open
	Posted = qledger.Posted
	Voided = qledger.Voided

	ExceedsCredits  = qledger.ExceedsCredits
	PendingNotFound = qledger.PendingNotFound
	AlreadyPosted   = qledger.AlreadyPosted
	AlreadyVoided   = qledger.AlreadyVoided

	LookupAccounts  = qledger.LookupAccounts
	LookupTransfers = qledger.LookupTransfers
	ListAccounts    = qledger.ListAccounts
	ListTransfers   = qledger.ListTransfers
	Totals          = qledger.Totals

	MaxBatch = qledger.MaxBatch
	MaxList  = qledger.MaxList
)

// NewAccount returns the event that opens an account.
func NewAccount(id string, flags AccountFlags) Event {
	return Event{Kind: qledger.CreateAccount, Account: Account{ID: id, Flags: flags}}
}

// NewTransfer returns the event that moves amount from debit to credit,
// in one step or, with Pending, reserved until posted or voided.
func NewTransfer(id, debit, credit string, amount uint64, flags TransferFlags, note string) Event {
	return Event{Kind: qledger.CreateTransfer, Transfer: Transfer{ID: id, Debit: debit, Credit: credit,
		Amount: amount, Flags: flags, Note: note}}
}

// Post returns the event that moves what pending reserved.
func Post(id, pending, note string) Event {
	return Event{Kind: qledger.CreateTransfer, Transfer: Transfer{ID: id, PendingID: pending, Flags: PostPending, Note: note}}
}

// Void returns the event that releases what pending reserved.
func Void(id, pending, note string) Event {
	return Event{Kind: qledger.CreateTransfer, Transfer: Transfer{ID: id, PendingID: pending, Flags: VoidPending, Note: note}}
}

// Purge returns the event that removes the settled accounts and the
// transfers whose IDs start with prefix.
func Purge(prefix string) Event { return Event{Kind: qledger.Purge, Prefix: prefix} }

// Available is what a balance that cannot go negative can still pay:
// credits minus debits, pending debits included.
func Available(a Account) int64 {
	return int64(a.CreditsPosted) - int64(a.DebitsPosted) - int64(a.DebitsPending)
}

// Balance is an account's posted credits minus its posted debits.
func Balance(a Account) int64 { return int64(a.CreditsPosted) - int64(a.DebitsPosted) }

// RefusedError reports a batch the ledger refused: nothing in it took
// effect.
type RefusedError struct {
	Codes []Code
}

// Code returns the code of the event that failed.
func (e *RefusedError) Code() Code {
	for _, c := range e.Codes {
		if c != qledger.OK && c != qledger.Exists && c != qledger.BatchFailed {
			return c
		}
	}
	return qledger.BatchFailed
}

func (e *RefusedError) Error() string { return fmt.Sprintf("ledger: batch refused: %s", e.Code()) }

// Refused returns the code of the event that made the ledger refuse a
// batch, if err says it did.
func Refused(err error) (Code, bool) {
	var r *RefusedError
	if errors.As(err, &r) {
		return r.Code(), true
	}
	return 0, false
}

// Client talks to the ledger cluster. It is safe for concurrent use: it
// holds a few sessions, each running one operation at a time.
type Client struct {
	sessions chan *cluster.Client
	nodes    map[raft.ID]string
	any      *cluster.Client // for node statuses
}

// New returns a client with the given number of sessions.
func New(nodes map[raft.ID]string, token string, sessions int) *Client {
	c := &Client{sessions: make(chan *cluster.Client, sessions), nodes: nodes, any: cluster.NewClient(nodes, token)}
	for range sessions {
		c.sessions <- cluster.NewClient(nodes, token)
	}
	return c
}

func (c *Client) call(ctx context.Context, read bool, cmd []byte) ([]byte, error) {
	var s *cluster.Client
	select {
	case s = <-c.sessions:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { c.sessions <- s }()
	return s.Call(ctx, read, cmd)
}

// Write applies a batch. A nil error means every event took effect now or
// before (OK or Exists); a *RefusedError means none did. Any other error
// leaves the outcome unknown: send the same batch again to learn it.
func (c *Client) Write(ctx context.Context, events ...Event) ([]Code, error) {
	res, err := c.call(ctx, false, qledger.EncodeEvents(events...))
	if err != nil {
		return nil, err
	}
	codes := qledger.DecodeCodes(res)
	if len(codes) != len(events) {
		return nil, fmt.Errorf("ledger: %d codes for %d events", len(codes), len(events))
	}
	if !qledger.Succeeded(codes) {
		return codes, &RefusedError{Codes: codes}
	}
	return codes, nil
}

// Query runs a linearizable read.
func (c *Client) Query(ctx context.Context, q Query) (Answer, error) {
	res, err := c.call(ctx, true, qledger.EncodeQuery(q))
	if err != nil {
		return Answer{}, err
	}
	return qledger.DecodeAnswer(res)
}

// Accounts looks up accounts by ID; those that do not exist are left out.
func (c *Client) Accounts(ctx context.Context, ids ...string) ([]Account, error) {
	a, err := c.Query(ctx, Query{Kind: qledger.LookupAccounts, IDs: ids})
	return a.Accounts, err
}

// Transfers looks up transfers by ID; those that do not exist are left out.
func (c *Client) Transfers(ctx context.Context, ids ...string) ([]Transfer, error) {
	a, err := c.Query(ctx, Query{Kind: qledger.LookupTransfers, IDs: ids})
	return a.Transfers, err
}

// Sums totals the ledger.
func (c *Client) Sums(ctx context.Context) (Sums, error) {
	a, err := c.Query(ctx, Query{Kind: qledger.Totals})
	return a.Sums, err
}

// NodeStatus is what a node says about itself.
type NodeStatus = cluster.Status

// IDs returns the nodes' IDs in order.
func (c *Client) IDs() []raft.ID {
	return slices.Sorted(maps.Keys(c.nodes))
}

// Nodes returns the status of every node that answers.
func (c *Client) Nodes(ctx context.Context) map[raft.ID]NodeStatus {
	out := map[raft.ID]NodeStatus{}
	for id := range c.nodes {
		if st, err := c.any.Status(ctx, id); err == nil {
			out[id] = st
		}
	}
	return out
}

// OpenTransfers lists every pending transfer neither posted nor voided
// whose ID starts with prefix, in the order they were made.
func (c *Client) OpenTransfers(ctx context.Context, prefix string) ([]Transfer, error) {
	return c.listTransfers(ctx, prefix, true)
}

// ListTransfers lists every transfer whose ID starts with prefix, in the
// order they were made.
func (c *Client) ListTransfers(ctx context.Context, prefix string) ([]Transfer, error) {
	return c.listTransfers(ctx, prefix, false)
}

func (c *Client) listTransfers(ctx context.Context, prefix string, openOnly bool) ([]Transfer, error) {
	var out []Transfer
	var after uint64
	for {
		a, err := c.Query(ctx, Query{Kind: qledger.ListTransfers, Prefix: prefix, AfterSeq: after, Limit: MaxList, OpenOnly: openOnly})
		if err != nil {
			return nil, err
		}
		out = append(out, a.Transfers...)
		if len(a.Transfers) < MaxList {
			return out, nil
		}
		after = a.Transfers[len(a.Transfers)-1].Seq
	}
}

// ListAccounts lists every account whose ID starts with prefix, in ID
// order.
func (c *Client) ListAccounts(ctx context.Context, prefix string) ([]Account, error) {
	var out []Account
	after := ""
	for {
		a, err := c.Query(ctx, Query{Kind: qledger.ListAccounts, Prefix: prefix, After: after, Limit: MaxList})
		if err != nil {
			return nil, err
		}
		out = append(out, a.Accounts...)
		if len(a.Accounts) < MaxList {
			return out, nil
		}
		after = a.Accounts[len(a.Accounts)-1].ID
	}
}
