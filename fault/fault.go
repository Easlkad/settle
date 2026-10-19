// Package fault breaks the sandbox on purpose, for visitors who want to see
// it hold up: it kills the ledger's leader through the supervisor that runs
// each ledger node, which starts the node again a few seconds later.
//
// Kills share one cooldown across every session, and a kill is refused
// while any node is still down: the ledger never loses its majority to a
// visitor.
package fault

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/Easlkad/quorum/cluster"
	"github.com/Easlkad/quorum/raft"
	"github.com/Easlkad/settle/ledger"
)

// Process is a node's process as its supervisor reports it.
type Process = cluster.ProcessStatus

var (
	// ErrNotReady says a node is down or the nodes do not agree on a
	// leader: killing one now could take the ledger's majority away.
	ErrNotReady = errors.New("fault: the ledger is not fully up")
	// ErrAdmin says a supervisor did not do what it was asked.
	ErrAdmin = errors.New("fault: supervisor refused")
)

// CooldownError says how long until the next kill.
type CooldownError struct{ Wait time.Duration }

func (e *CooldownError) Error() string { return fmt.Sprintf("fault: cooling down for %s", e.Wait) }

// Ledger kills ledger leaders.
type Ledger struct {
	ledger *ledger.Client
	admins map[raft.ID]string
	token  string
	http   *http.Client
	// Cooldown is the least time between two kills.
	Cooldown time.Duration
	now      func() time.Time

	mu    sync.Mutex
	until time.Time
}

// New returns a Ledger that reaches each node's supervisor at its admin
// URL, with the token the nodes share.
func New(lc *ledger.Client, admins map[raft.ID]string, token string, cooldown time.Duration) *Ledger {
	return &Ledger{ledger: lc, admins: admins, token: token, http: &http.Client{Timeout: 2 * time.Second},
		Cooldown: cooldown, now: time.Now}
}

// Reserve takes the cooldown for a kill about to happen. Release gives it
// back if the kill does not happen after all.
func (l *Ledger) Reserve() (release func(), err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	if wait := l.until.Sub(now); wait > 0 {
		return nil, &CooldownError{Wait: wait}
	}
	l.until = now.Add(l.Cooldown)
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			l.until = time.Time{}
			l.mu.Unlock()
		})
	}, nil
}

// ReadyAt is when the cooldown ends; zero when there is none.
func (l *Ledger) ReadyAt() time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.until.After(l.now()) {
		return l.until
	}
	return time.Time{}
}

// Processes asks every supervisor about its node; those that do not
// answer are left out.
func (l *Ledger) Processes(ctx context.Context) map[raft.ID]Process {
	out := map[raft.ID]Process{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for id := range l.admins {
		wg.Go(func() {
			var p Process
			if l.admin(ctx, id, http.MethodGet, "/process", &p) == nil {
				mu.Lock()
				out[id] = p
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return out
}

// KillLeader kills the node every other node follows and returns it with
// its term. It refuses unless every node runs and answers.
func (l *Ledger) KillLeader(ctx context.Context) (raft.ID, uint64, error) {
	procs := l.Processes(ctx)
	nodes := l.ledger.Nodes(ctx)
	lead, term := raft.None, uint64(0)
	for id := range l.admins {
		st, ok := nodes[id]
		if !ok || procs[id].State != "running" {
			return raft.None, 0, ErrNotReady
		}
		if st.State == "leader" && st.Term >= term {
			lead, term = id, st.Term
		}
	}
	for _, st := range nodes {
		if lead == raft.None || st.Lead != lead {
			return raft.None, 0, ErrNotReady
		}
	}
	if err := l.admin(ctx, lead, http.MethodPost, "/kill", nil); err != nil {
		return raft.None, 0, err
	}
	return lead, term, nil
}

func (l *Ledger) admin(ctx context.Context, id raft.ID, method, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, l.admins[id]+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+l.token)
	resp, err := l.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("%w: %s %s on node %d: %s", ErrAdmin, method, path, id, resp.Status)
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}
