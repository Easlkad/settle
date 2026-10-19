// Package ledgertest runs a ledger cluster inside a test: real quorum nodes
// replicating the ledger, each behind its own HTTP server on localhost. A
// node can be stopped and started again from its directory while its
// address stays the same; meanwhile its server answers 503.
package ledgertest

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/Easlkad/quorum/cluster"
	"github.com/Easlkad/quorum/raft"
)

// Token is what the nodes require of their callers.
const Token = "ledgertest"

// Cluster is a running ledger cluster.
type Cluster struct {
	// Nodes maps every node to its URL.
	Nodes map[raft.ID]string

	t     testing.TB
	dir   string
	mu    sync.Mutex
	nodes map[raft.ID]*cluster.Node
}

// Start runs a cluster of size nodes until the test ends.
func Start(t testing.TB, size int) *Cluster {
	t.Helper()
	c := &Cluster{Nodes: map[raft.ID]string{}, t: t, dir: t.TempDir(), nodes: map[raft.ID]*cluster.Node{}}
	for i := 1; i <= size; i++ {
		id := raft.ID(i)
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		c.Nodes[id] = "http://" + l.Addr().String()
		srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if n := c.node(id); n != nil {
				n.Handler().ServeHTTP(w, r)
				return
			}
			http.Error(w, "down", http.StatusServiceUnavailable)
		})}
		go srv.Serve(l)
		t.Cleanup(func() { srv.Close() })
	}
	for _, id := range c.IDs() {
		c.StartNode(id)
	}
	t.Cleanup(func() {
		for _, id := range c.IDs() {
			c.StopNode(id)
		}
	})
	return c
}

// IDs returns the node IDs in order.
func (c *Cluster) IDs() []raft.ID {
	ids := make([]raft.ID, 0, len(c.Nodes))
	for id := range c.Nodes {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// StartNode starts a stopped node from its directory.
func (c *Cluster) StartNode(id raft.ID) {
	c.t.Helper()
	n, err := cluster.Start(cluster.Config{
		ID: id, Peers: c.Nodes, Dir: filepath.Join(c.dir, fmt.Sprint(id)), Service: cluster.Ledger, Token: Token,
		Tick: 10 * time.Millisecond, SnapshotEvery: 32, NoSync: true, Logger: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		c.t.Fatalf("start node %d: %v", id, err)
	}
	c.mu.Lock()
	c.nodes[id] = n
	c.mu.Unlock()
}

// StopNode stops a node, as a crash would, keeping its directory.
func (c *Cluster) StopNode(id raft.ID) {
	c.mu.Lock()
	n := c.nodes[id]
	c.nodes[id] = nil
	c.mu.Unlock()
	if n != nil {
		n.Stop()
		if err := n.Err(); err != nil {
			c.t.Errorf("node %d failed: %v", id, err)
		}
	}
}

func (c *Cluster) node(id raft.ID) *cluster.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

// Status returns a running node's status.
func (c *Cluster) Status(id raft.ID) (cluster.Status, bool) {
	n := c.node(id)
	if n == nil {
		return cluster.Status{}, false
	}
	return n.Status(), true
}

// Leader waits for a node that leads and that every running node follows.
func (c *Cluster) Leader() raft.ID {
	c.t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		lead, agreed := raft.None, true
		for _, id := range c.IDs() {
			st, ok := c.Status(id)
			if !ok {
				continue
			}
			if st.State == "leader" {
				lead = id
			}
			if st.Lead == raft.None || lead != raft.None && st.Lead != lead {
				agreed = false
			}
		}
		if agreed && lead != raft.None {
			return lead
		}
	}
	c.t.Fatal("no leader that all running nodes follow")
	return raft.None
}

// Converged waits until every node runs and has applied the same last
// index, and returns that index.
func (c *Cluster) Converged() uint64 {
	c.t.Helper()
	var sts []cluster.Status
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		sts = sts[:0]
		same := true
		for _, id := range c.IDs() {
			st, ok := c.Status(id)
			sts = append(sts, st)
			if !ok || st.Applied != st.LastIndex || st.LastIndex != sts[0].LastIndex {
				same = false
			}
		}
		if same {
			return sts[0].Applied
		}
	}
	c.t.Fatalf("nodes did not converge: %+v", sts)
	return 0
}

// Supervisors serves a stand-in for each node's supervisor (quorum
// supervise), behind Token: POST /kill stops the node and starts it again
// after restart, GET /process reports the node's ProcessStatus. It returns
// each node's admin URL.
func (c *Cluster) Supervisors(restart time.Duration) map[raft.ID]string {
	var mu sync.Mutex
	procs := map[raft.ID]*cluster.ProcessStatus{}
	timers := map[raft.ID]*time.Timer{}
	closed := false
	c.t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		closed = true
		for _, t := range timers {
			t.Stop()
		}
	})
	urls := map[raft.ID]string{}
	for _, id := range c.IDs() {
		procs[id] = &cluster.ProcessStatus{State: "running", PID: 1000 + int(id), Since: time.Now().UnixMilli()}
		mux := http.NewServeMux()
		mux.HandleFunc("POST /kill", func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			p := procs[id]
			if closed || p.State != "running" {
				http.Error(w, "node is not running", http.StatusConflict)
				return
			}
			c.StopNode(id)
			now := time.Now()
			*p = cluster.ProcessStatus{State: "killed", Restarts: p.Restarts, Since: now.UnixMilli(), RestartAt: now.Add(restart).UnixMilli()}
			timers[id] = time.AfterFunc(restart, func() {
				mu.Lock()
				defer mu.Unlock()
				if closed {
					return
				}
				c.StartNode(id)
				*p = cluster.ProcessStatus{State: "running", PID: p.PID + 1000, Restarts: p.Restarts + 1, Since: time.Now().UnixMilli()}
			})
			w.WriteHeader(http.StatusNoContent)
		})
		mux.HandleFunc("GET /process", func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			p := *procs[id]
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(p)
		})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer "+Token {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			mux.ServeHTTP(w, r)
		}))
		c.t.Cleanup(srv.Close)
		urls[id] = srv.URL
	}
	return urls
}
