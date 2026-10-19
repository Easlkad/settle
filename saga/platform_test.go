package saga_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Easlkad/relay/verify"
	"github.com/Easlkad/settle/api"
	"github.com/Easlkad/settle/payment"
	"github.com/Easlkad/settle/reconcile"
	"github.com/Easlkad/settle/sandbox"
	"github.com/Easlkad/settle/store"
)

// platformReceiver is a platform's webhook receiver, as rush will run one:
// it verifies each event with the secret its session's opening showed and
// acts on each once.
type platformReceiver struct {
	key, url string

	mu       sync.Mutex
	secrets  map[string]string
	acted    map[string]string // webhook-id → event type and payment
	rejected int
}

func newPlatformReceiver(t *testing.T) *platformReceiver {
	pr := &platformReceiver{key: sandbox.PlatformKeyPrefix + payment.RandomString(32), secrets: map[string]string{},
		acted: map[string]string{}}
	srv := httptest.NewServer(http.HandlerFunc(pr.receive))
	t.Cleanup(srv.Close)
	pr.url = srv.URL + "/hooks/settle"
	return pr
}

func (pr *platformReceiver) receive(w http.ResponseWriter, r *http.Request) {
	session, ok := strings.CutPrefix(r.URL.Path, "/hooks/settle/")
	body, _ := io.ReadAll(r.Body)
	pr.mu.Lock()
	defer pr.mu.Unlock()
	secret := pr.secrets[session]
	if !ok || secret == "" {
		http.Error(w, "unknown session", http.StatusGone)
		return
	}
	v, err := verify.New(secret)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	id, err := v.Verify(r.Header, body)
	if err != nil {
		pr.rejected++
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	var env struct {
		Type string
		Data struct {
			PaymentID string `json:"payment_id"`
		}
	}
	if json.Unmarshal(body, &env) != nil {
		http.Error(w, "bad body", http.StatusBadRequest)
		return
	}
	if _, seen := pr.acted[id]; !seen {
		pr.acted[id] = env.Type + " " + env.Data.PaymentID
	}
}

func (e *env) platformDo(method, path, session, idem, body string) (int, map[string]any) {
	e.t.Helper()
	req, err := http.NewRequest(method, e.url+path, strings.NewReader(body))
	if err != nil {
		e.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+e.platform.key)
	if session != "" {
		req.Header.Set(api.SessionHeader, session)
	}
	if idem != "" {
		req.Header.Set("Idempotency-Key", idem)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer res.Body.Close()
	var v map[string]any
	if err = json.NewDecoder(res.Body).Decode(&v); err != nil {
		e.t.Fatal(err)
	}
	return res.StatusCode, v
}

// A platform's session pays like a visitor's. Its events go to the
// platform's receiver, signed with the secret its opening showed;
// reconciliation holds its books against what it started with, deletes
// a platform endpoint no session owns, and the session closes like any.
func TestPlatformSession(t *testing.T) {
	cfg := testConfig()
	cfg.Grace = 0
	e := setup(t, cfg)
	e.worker(time.Second)
	ctx := context.Background()

	status, v := e.platformDo("POST", "/v1/platform/sessions", "", "", `{"reference":"sale-1"}`)
	if status != http.StatusCreated {
		t.Fatalf("open: %d %v", status, v)
	}
	ses := v["id"].(string)
	hook := v["webhook"].(map[string]any)
	if hook["url"] != e.platform.url+"/"+ses || !strings.HasPrefix(hook["secret"].(string), "whsec_") {
		t.Fatalf("webhook: %v", hook)
	}
	e.platform.mu.Lock()
	e.platform.secrets[ses] = hook["secret"].(string)
	e.platform.mu.Unlock()

	pay := func(order string, scenario payment.Scenario) string {
		body := fmt.Sprintf(`{"amount":4500,"scenario":%q,"description":"order %s","confirm":true}`, scenario, order)
		status, v := e.platformDo("POST", "/v1/payments", ses, order, body)
		if status != http.StatusCreated {
			t.Fatalf("pay %s: %d %v", order, status, v)
		}
		return v["id"].(string)
	}
	ok, declined, timeout, refunded := pay("o1", payment.ScenarioOK), pay("o2", payment.ScenarioDeclined),
		pay("o3", payment.ScenarioBankTimeout), pay("o4", payment.ScenarioOK)
	e.want(e.settled(ok, false), payment.Succeeded, "")
	e.want(e.settled(declined, false), payment.Failed, "card_declined")
	e.want(e.settled(timeout, false), payment.Succeeded, "")
	e.want(e.settled(refunded, false), payment.Succeeded, "")
	if status, v := e.platformDo("POST", "/v1/payments/"+refunded+"/refund", ses, "r4", ""); status != http.StatusOK {
		t.Fatalf("refund: %d %v", status, v)
	}
	e.want(e.settled(refunded, true), payment.Refunded, "")

	want := map[string]bool{"payment.succeeded " + ok: true, "payment.failed " + declined: true, "payment.succeeded " + timeout: true,
		"payment.succeeded " + refunded: true, "payment.refunded " + refunded: true}
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		e.platform.mu.Lock()
		got := map[string]bool{}
		for _, ev := range e.platform.acted {
			got[ev] = true
		}
		n, rejected := len(e.platform.acted), e.platform.rejected
		e.platform.mu.Unlock()
		if n == len(want) && fmt.Sprint(got) == fmt.Sprint(want) && rejected == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("platform received %v (%d rejected), want %v", got, rejected, want)
		}
	}
	if rep := e.reconcile(); !rep.Clean || len(rep.Findings) > 0 {
		t.Fatalf("reconciliation: %+v", rep)
	}
	// The pool customer paid for two orders and got the refunded one back;
	// the merchant was paid three, less fees, and paid the refund.
	fee := payment.Fee(4500)
	_, bal := e.platformDo("GET", "/v1/balance", ses, "", "")
	cust, merch := bal["customer"].(map[string]any), bal["merchant"].(map[string]any)
	if cust["balance"] != float64(sandbox.DefaultPlatformConfig.Funds-2*4500) ||
		merch["balance"] != float64(sandbox.DefaultPlatformConfig.MerchantFunds+3*(4500-fee)-4500) {
		t.Fatalf("balance: %v", bal)
	}

	// A platform endpoint no session owns is reconciliation's to delete.
	if _, err := e.hub.Open(ctx, store.Session{ID: "ses_ghostplatform00000", Platform: "rush"}); err != nil {
		t.Fatal(err)
	}
	rep := e.reconcile()
	if len(rep.Findings) != 1 || rep.Findings[0].Kind != reconcile.OrphanEndpoint || !rep.Findings[0].Fixed {
		t.Fatalf("ghost endpoint: %+v", rep)
	}

	if _, err := e.pool.Exec(ctx, `UPDATE settle_sessions SET expires_at = now() - interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	if n, err := e.sb.Sweep(ctx); err != nil || n != 1 {
		t.Fatalf("closed %d: %v", n, err)
	}
	if eps, err := e.hub.Endpoints(ctx); err != nil || len(eps) != 0 {
		t.Fatalf("endpoints left: %v %v", eps, err)
	}
	if rep := e.reconcile(); !rep.Clean || len(rep.Findings) > 0 {
		t.Fatalf("reconciliation after close: %+v", rep)
	}
}
