// Command settle serves the sandbox payment API.
//
//	settle -addr :8089 -ledger 1=http://settle-ledger1:8080,2=http://settle-ledger2:8080,3=http://settle-ledger3:8080
//
// DATABASE_URL names the Postgres database (its search_path picks the
// schema) and SETTLE_LEDGER_TOKEN is the token the ledger nodes require.
// Migrations run at start.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Easlkad/quorum/raft"
	"github.com/Easlkad/settle/api"
	"github.com/Easlkad/settle/ledger"
	"github.com/Easlkad/settle/sandbox"
	"github.com/Easlkad/settle/store"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if err := run(logger); err != nil {
		logger.Error("settle", "err", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	var (
		addr       = flag.String("addr", ":8089", "listen address")
		ledgerFlag = flag.String("ledger", "", "every ledger node as id=url, comma separated")
		sessions   = flag.Int("ledger-sessions", 8, "concurrent ledger sessions")
		sweepEvery = flag.Duration("sweep", 30*time.Second, "how often expired sessions are closed")
	)
	flag.Parse()
	nodes, err := parseNodes(*ledgerFlag)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		return err
	}
	defer pool.Close()
	if err = store.Migrate(ctx, pool); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	sb := sandbox.New(store.New(pool), ledger.New(nodes, os.Getenv("SETTLE_LEDGER_TOKEN"), *sessions), sandbox.DefaultConfig, logger)
	for {
		if err = sb.Setup(ctx); err == nil {
			break
		}
		logger.Warn("waiting for the ledger", "err", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	go sb.Run(ctx, *sweepEvery)

	mux := http.NewServeMux()
	mux.Handle("/v1/", api.New(sb, nil, logger))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := pool.Ping(ctx); err != nil {
			http.Error(w, "database unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte("ok\n"))
	})
	srv := &http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second,
		WriteTimeout: 30 * time.Second, IdleTimeout: time.Minute}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		srv.Shutdown(shutdown)
	}()
	logger.Info("settle listening", "addr", *addr, "ledger_nodes", len(nodes))
	if err = srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func parseNodes(s string) (map[raft.ID]string, error) {
	nodes := map[raft.ID]string{}
	for item := range strings.SplitSeq(s, ",") {
		idText, url, ok := strings.Cut(strings.TrimSpace(item), "=")
		id, err := strconv.ParseUint(idText, 10, 64)
		if !ok || err != nil || id == 0 || url == "" {
			return nil, fmt.Errorf("-ledger: want id=url, got %q", item)
		}
		if _, dup := nodes[raft.ID(id)]; dup {
			return nil, fmt.Errorf("-ledger: node %d given twice", id)
		}
		nodes[raft.ID(id)] = url
	}
	return nodes, nil
}
