// Command settle serves the sandbox payment API.
//
//	settle -addr :8089 -ledger 1=http://settle-ledger1:8080,2=http://settle-ledger2:8080,3=http://settle-ledger3:8080 \
//	  -ledger-admin 1=http://settle-ledger1:8081,2=http://settle-ledger2:8081,3=http://settle-ledger3:8081
//
// The sandbox panel is served at /, the API under /v1/. With -ledger-admin,
// naming the supervisor (quorum supervise) of each ledger node, visitors may
// kill the ledger's leader in the middle of a payment.
//
// Opening sessions is limited per client address (-session-limit). Behind a
// proxy, -client-ip-header and -trusted-proxies name where it puts the
// visitor's address and the networks it is believed from; otherwise every
// visitor would share the proxy's allowance.
//
// Platforms, merchants such as rush that sell with settle all the time,
// are named by -platform with their webhook receivers; each one's key is
// in $SETTLE_PLATFORM_KEY_<NAME>. A platform opens a session per sale with
// POST /v1/platform/sessions, outside the visitors' limits.
//
// DATABASE_URL names the Postgres database (its search_path picks the
// schema) and SETTLE_LEDGER_TOKEN is the token the ledger nodes require.
// Migrations, settle's, conveyor's and relay's, run at start. The same
// process runs the payment sagas on conveyor, webhook delivery on relay,
// the periodic reconciliation, and the sandbox bank and webhook receiver,
// each on a loopback address of its own.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Easlkad/conveyor"

	"github.com/Easlkad/quorum/raft"
	"github.com/Easlkad/settle/api"
	"github.com/Easlkad/settle/bank"
	"github.com/Easlkad/settle/fault"
	"github.com/Easlkad/settle/ledger"
	"github.com/Easlkad/settle/reconcile"
	"github.com/Easlkad/settle/saga"
	"github.com/Easlkad/settle/sandbox"
	"github.com/Easlkad/settle/store"
	"github.com/Easlkad/settle/web"
	"github.com/Easlkad/settle/webhook"
	"github.com/Easlkad/throttle"
	"github.com/Easlkad/throttle/throttlehttp"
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
		addr           = flag.String("addr", ":8089", "listen address")
		ledgerFlag     = flag.String("ledger", "", "every ledger node as id=url, comma separated")
		sessions       = flag.Int("ledger-sessions", 8, "concurrent ledger sessions")
		sweepEvery     = flag.Duration("sweep", 30*time.Second, "how often expired sessions are closed")
		bankAddr       = flag.String("bank-addr", "127.0.0.1:8090", "the sandbox bank's listen address; keep it loopback")
		bankWait       = flag.Duration("bank-timeout", 3*time.Second, "how long a bank call waits for an answer")
		workers        = flag.Int("workers", 16, "saga steps run at once")
		hooksAddr      = flag.String("hooks-addr", "127.0.0.1:8091", "the sandbox webhook receiver's listen address; keep it loopback")
		reconcileEvery = flag.Duration("reconcile", time.Minute, "how often the books are reconciled")
		cleanupEvery   = flag.Duration("cleanup", 10*time.Minute, "how often finished sagas of closed sessions are deleted")
		cooldown       = flag.Duration("reconcile-cooldown", 10*time.Second, "how soon after a run visitors may ask for another")
		adminFlag      = flag.String("ledger-admin", "", "every ledger node's supervisor as id=url, comma separated; empty disables killing the leader")
		faultCooldown  = flag.Duration("fault-cooldown", 30*time.Second, "how soon after one kill of the ledger leader visitors may make another")
		siteURL        = flag.String("site", os.Getenv("SITE_URL"), "the showcase site the panel links to (default $SITE_URL)")
		sessionLimit   = flag.Int("session-limit", 5, "sessions a client address may open per -session-window; 0 for no limit")
		sessionWindow  = flag.Duration("session-window", 10*time.Minute, "the window of -session-limit")
		ipHeader       = flag.String("client-ip-header", "", "the header a trusted proxy puts the client address in, such as X-Real-IP")
		trustedFlag    = flag.String("trusted-proxies", "", "networks whose -client-ip-header is believed, comma separated CIDRs")
		platformFlag   = flag.String("platform", "", "platforms as name=webhook receiver URL, comma separated; each one's key is in $SETTLE_PLATFORM_KEY_<NAME>")
		platformTTL    = flag.Duration("platform-ttl", sandbox.DefaultPlatformConfig.TTL, "how long a platform's session lasts")
		platformMax    = flag.Int("platform-sessions", sandbox.DefaultPlatformConfig.MaxSessions, "sessions each platform may have at once")
		platformPays   = flag.Int("platform-payments", sandbox.DefaultPlatformConfig.MaxPayments, "payments a platform's session may make")
	)
	flag.Parse()
	nodes, err := parseNodes("ledger", *ledgerFlag)
	if err != nil {
		return err
	}
	platforms, err := parsePlatforms(*platformFlag)
	if err != nil {
		return err
	}
	var trusted []netip.Prefix
	for _, s := range strings.FieldsFunc(*trustedFlag, func(r rune) bool { return r == ',' }) {
		p, err := netip.ParsePrefix(strings.TrimSpace(s))
		if err != nil {
			return fmt.Errorf("-trusted-proxies: %w", err)
		}
		trusted = append(trusted, p)
	}
	if *ipHeader != "" && len(trusted) == 0 {
		return errors.New("-client-ip-header: has no effect without -trusted-proxies")
	}
	var admins map[raft.ID]string
	if *adminFlag != "" {
		if admins, err = parseNodes("ledger-admin", *adminFlag); err != nil {
			return err
		}
		for id := range admins {
			if _, ok := nodes[id]; !ok || len(admins) != len(nodes) {
				return fmt.Errorf("-ledger-admin: want a supervisor for each of the %d ledger nodes", len(nodes))
			}
		}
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
	if err = conveyor.Migrate(ctx, pool); err != nil {
		return fmt.Errorf("migrate conveyor: %w", err)
	}
	if err = webhook.Migrate(ctx, pool); err != nil {
		return fmt.Errorf("migrate relay: %w", err)
	}
	st := store.New(pool)
	lc := ledger.New(nodes, os.Getenv("SETTLE_LEDGER_TOKEN"), *sessions)
	sb := sandbox.New(st, lc, sandbox.DefaultConfig, logger)
	sb.Platforms = platforms
	sb.Platform.TTL, sb.Platform.MaxSessions, sb.Platform.MaxPayments = *platformTTL, *platformMax, *platformPays

	bankLn, err := net.Listen("tcp", *bankAddr)
	if err != nil {
		return fmt.Errorf("bank: %w", err)
	}
	bankSrv := &http.Server{Handler: bank.NewServer(pool, bank.DefaultConfig).Handler(), ReadHeaderTimeout: 5 * time.Second}
	go bankSrv.Serve(bankLn)
	defer bankSrv.Close()

	// Every session's events go out through relay, to the session's own
	// endpoint at the receiver, inside the transaction that records them.
	hooksLn, err := net.Listen("tcp", *hooksAddr)
	if err != nil {
		return fmt.Errorf("webhook receiver: %w", err)
	}
	hooksCfg := webhook.DefaultConfig
	hooksCfg.Logger = logger
	hub, err := webhook.New(pool, "http://"+hooksLn.Addr().String(), hooksCfg)
	if err != nil {
		return err
	}
	st.Outbox, sb.Webhooks = hub.Publish, hub
	// A platform's sessions deliver to the platform's receiver instead.
	hub.Platforms = map[string]string{}
	for _, p := range platforms {
		hub.Platforms[p.Name] = p.WebhookURL
	}
	hooksSrv := &http.Server{Handler: hub.Receiver(logger).Handler(), ReadHeaderTimeout: 5 * time.Second}
	go hooksSrv.Serve(hooksLn)
	defer hooksSrv.Close()

	// The API starts workflows through an enqueue-only client; cc runs them.
	enqueue, err := conveyor.NewClient(pool, nil, conveyor.Config{Logger: logger})
	if err != nil {
		return err
	}
	sg := saga.New(enqueue, st, lc, bank.NewClient("http://"+bankLn.Addr().String(), *bankWait), saga.DefaultConfig, logger)
	var registry conveyor.Workers
	rec := reconcile.New(sb, hub, logger)
	if err = errors.Join(sg.Register(&registry), rec.Register(&registry)); err != nil {
		return err
	}
	cc, err := conveyor.NewClient(pool, &registry, conveyor.Config{
		Queues: map[string]int{saga.Queue: *workers}, RetryBase: 500 * time.Millisecond, RetryMax: 30 * time.Second, Logger: logger,
	})
	if err != nil {
		return err
	}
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
	if err = errors.Join(cc.UpsertPeriodic(ctx, reconcile.Periodic(saga.Queue, "@every "+reconcileEvery.String())),
		cc.UpsertPeriodic(ctx, saga.CleanupPeriodic("@every "+cleanupEvery.String()))); err != nil {
		return err
	}
	go func() {
		err := hub.Run(ctx)
		if ctx.Err() == nil {
			logger.Error("webhook delivery stopped", "err", err)
			stop()
		}
	}()
	conveyorDone := make(chan error, 1)
	go func() {
		err := cc.Run(ctx)
		if ctx.Err() == nil {
			// Payments would stop moving: stop serving them too.
			logger.Error("conveyor stopped", "err", err)
			stop()
		}
		conveyorDone <- err
	}()

	mux := http.NewServeMux()
	opts := api.Options{Saga: sg, Webhooks: hub, Reconciler: rec, ReconcileCooldown: *cooldown, FaultWait: 5 * time.Second}
	if admins != nil {
		opts.Faults = fault.New(lc, admins, os.Getenv("SETTLE_LEDGER_TOKEN"), *faultCooldown)
	}
	if *sessionLimit > 0 {
		// A full bucket at first, refilled one session at a time over the window.
		rate := throttle.Rate{N: *sessionLimit, Per: *sessionWindow}
		opts.SessionLimit = throttle.NewMemory(throttle.TokenBucket{Capacity: *sessionLimit, Rate: rate})
		opts.ClientKey = throttlehttp.ClientIP(*ipHeader, trusted...)
	}
	mux.Handle("/v1/", api.New(sb, logger, opts))
	mux.Handle("/", web.New(logger, web.Options{Notice: api.Notice, Funds: sb.Funds, MerchantFunds: sb.MerchantFunds,
		MaxPayments: sb.MaxPayments, TTL: sb.TTL, Faults: admins != nil, SiteURL: strings.TrimSuffix(*siteURL, "/")}))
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
	// Steps under way get conveyor's shutdown timeout to finish; the rest
	// are taken up again at the next start.
	if err = <-conveyorDone; err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("conveyor: %w", err)
	}
	return nil
}

func parseNodes(flagName, s string) (map[raft.ID]string, error) {
	nodes := map[raft.ID]string{}
	for item := range strings.SplitSeq(s, ",") {
		idText, url, ok := strings.Cut(strings.TrimSpace(item), "=")
		id, err := strconv.ParseUint(idText, 10, 64)
		if !ok || err != nil || id == 0 || url == "" {
			return nil, fmt.Errorf("-%s: want id=url, got %q", flagName, item)
		}
		if _, dup := nodes[raft.ID(id)]; dup {
			return nil, fmt.Errorf("-%s: node %d given twice", flagName, id)
		}
		nodes[raft.ID(id)] = url
	}
	return nodes, nil
}

// parsePlatforms reads -platform, taking each platform's key from the
// environment so that it never shows in a process list.
func parsePlatforms(s string) ([]sandbox.Platform, error) {
	var out []sandbox.Platform
	for item := range strings.SplitSeq(s, ",") {
		if item = strings.TrimSpace(item); item == "" {
			continue
		}
		name, hook, ok := strings.Cut(item, "=")
		u, err := url.Parse(hook)
		if !ok || name == "" || strings.IndexFunc(name, func(r rune) bool { return !('a' <= r && r <= 'z') }) >= 0 ||
			err != nil || u.Scheme != "http" && u.Scheme != "https" || u.Host == "" || strings.HasSuffix(hook, "/") {
			return nil, fmt.Errorf("-platform: want name=http(s)://receiver (lowercase name, no trailing slash), got %q", item)
		}
		for _, p := range out {
			if p.Name == name {
				return nil, fmt.Errorf("-platform: %s given twice", name)
			}
		}
		env := "SETTLE_PLATFORM_KEY_" + strings.ToUpper(name)
		key := os.Getenv(env)
		if !sandbox.ValidPlatformKey(key) {
			return nil, fmt.Errorf("-platform %s: $%s must be %s followed by 32 letters and digits", name, env, sandbox.PlatformKeyPrefix)
		}
		out = append(out, sandbox.Platform{Name: name, KeyHash: sandbox.HashKey(key), WebhookURL: hook})
	}
	return out, nil
}
