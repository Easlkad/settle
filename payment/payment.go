// Package payment holds what a payment is: its statuses and the one-way
// transitions between them, the bank scenarios a visitor can pick and the
// limits on amounts. It knows nothing about storage.
package payment

import (
	"crypto/rand"
	"slices"
)

// Status is where a payment stands.
type Status string

const (
	RequiresConfirmation Status = "requires_confirmation"
	Processing           Status = "processing"
	Succeeded            Status = "succeeded"
	Failed               Status = "failed"
	Refunded             Status = "refunded"
)

var transitions = map[Status][]Status{
	RequiresConfirmation: {Processing},
	Processing:           {Succeeded, Failed},
	Succeeded:            {Refunded},
}

// CanTransition reports whether a payment may go from one status to the
// other. Transitions only go forward; failed and refunded are final.
func CanTransition(from, to Status) bool { return slices.Contains(transitions[from], to) }

// Final reports whether nothing can follow s.
func (s Status) Final() bool { return len(transitions[s]) == 0 }

// Valid reports whether s is a known status.
func (s Status) Valid() bool {
	switch s {
	case RequiresConfirmation, Processing, Succeeded, Failed, Refunded:
		return true
	}
	return false
}

// Scenario tells the sandbox bank how to answer a payment. It stands in for
// a card: settle never takes card data.
type Scenario string

const (
	ScenarioOK                Scenario = "ok"
	ScenarioDeclined          Scenario = "declined"
	ScenarioInsufficientFunds Scenario = "insufficient_funds"
	// ScenarioBankTimeout: the bank does not answer in time, and whether
	// it charged is unknown until settle asks it.
	ScenarioBankTimeout Scenario = "bank_timeout"
	ScenarioBankSlow    Scenario = "bank_slow"
)

// Scenarios lists every scenario, in the order the panel shows them.
var Scenarios = []Scenario{ScenarioOK, ScenarioDeclined, ScenarioInsufficientFunds, ScenarioBankTimeout, ScenarioBankSlow}

// Valid reports whether s is a known scenario.
func (s Scenario) Valid() bool { return slices.Contains(Scenarios, s) }

// Amounts are whole minor units of the sandbox's one made-up unit, the
// credit: 100 minor units make one credit.
const (
	Unit        = "credit"
	MinorUnits  = 100
	MinAmount   = 1
	MaxAmount   = 1_000_000 * MinorUnits
	MaxDescribe = 200
)

// FeePercent is the sandbox's fee on a payment. A refund does not give the
// fee back.
const FeePercent = 2

// Fee is the fee on amount, rounded down: payments under 50 minor units
// pay none.
func Fee(amount int64) int64 { return amount * FeePercent / 100 }

const idAlphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"

// RandomString returns n characters from [0-9A-Za-z] chosen by crypto/rand.
func RandomString(n int) string {
	b := make([]byte, n)
	for i := range b {
		for {
			var c [1]byte
			rand.Read(c[:])
			// 62*4 = 248: rejecting the rest keeps every character equally likely.
			if c[0] < 248 {
				b[i] = idAlphabet[c[0]%62]
				break
			}
		}
	}
	return string(b)
}

// NewID returns a payment ID.
func NewID() string { return "pay_" + RandomString(20) }
