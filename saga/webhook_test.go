package saga_test

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Easlkad/settle/payment"
	"github.com/Easlkad/settle/store"
	"github.com/Easlkad/settle/webhook"
)

// waitFor polls cond until it holds or ten seconds pass.
func (e *env) waitFor(what string, cond func() bool) {
	e.t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !cond(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			e.t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func (e *env) mode(key, mode string) {
	e.t.Helper()
	if status, v := e.do("POST", "/v1/webhooks/receiver", key, `{"mode":"`+mode+`"}`); status != http.StatusOK || v["receiver_mode"] != mode {
		e.t.Fatalf("set mode %s: %d %v", mode, status, v)
	}
}

// event returns the payment's event of a type.
func (e *env) event(ses, paymentID, typ string) store.Event {
	e.t.Helper()
	events, err := e.st.Events(context.Background(), ses, "", 100)
	if err != nil {
		e.t.Fatal(err)
	}
	for _, ev := range events {
		if ev.PaymentID == paymentID && ev.Type == typ {
			return ev
		}
	}
	e.t.Fatalf("payment %s has no %s event", paymentID, typ)
	return store.Event{}
}

// receipts returns what the session's receiver got of an event, oldest
// first.
func (e *env) receipts(ses, eventID string) []webhook.Receipt {
	e.t.Helper()
	all, err := webhook.Inbox(context.Background(), e.pool, ses, 1000)
	if err != nil {
		e.t.Fatal(err)
	}
	var out []webhook.Receipt
	for i := len(all) - 1; i >= 0; i-- {
		if r := all[i]; r.EventID != nil && *r.EventID == eventID {
			out = append(out, r)
		}
	}
	return out
}

func (e *env) endpointID(ses string) int64 {
	e.t.Helper()
	s, err := e.st.Session(context.Background(), ses)
	if err != nil || s.WebhookEndpointID == nil {
		e.t.Fatalf("session %s: %+v %v", ses, s, err)
	}
	return *s.WebhookEndpointID
}

// delivery returns the session's delivery under a webhook-id.
func (e *env) delivery(ses, webhookID string) webhook.Delivery {
	e.t.Helper()
	ds, err := e.hub.Deliveries(context.Background(), e.endpointID(ses), 50)
	if err != nil {
		e.t.Fatal(err)
	}
	for _, d := range ds {
		if d.WebhookID == webhookID {
			return d
		}
	}
	e.t.Fatalf("no delivery %s", webhookID)
	return webhook.Delivery{}
}

func count(rs []webhook.Receipt, outcome string) int {
	n := 0
	for _, r := range rs {
		if r.Outcome == outcome {
			n++
		}
	}
	return n
}

// pay makes a payment, confirms it and waits for it to settle.
func (e *env) pay(key string, amount int64, scenario payment.Scenario) string {
	e.t.Helper()
	id := e.create(key, amount, scenario)
	e.post(key, id, "confirm")
	e.settled(id, false)
	return id
}

// A receiver that fails gets the event again until it takes it; one that
// takes it and never answers gets it again too, and recognises it. Either
// way the event is acted on once. A delivery that gives up can be resent.
func TestWebhookReceiverModes(t *testing.T) {
	e := setup(t, testConfig())
	e.worker(time.Second)
	key, ses := e.open()
	status, v := e.do("GET", "/v1/webhooks", key, "")
	ep, _ := v["endpoint"].(map[string]any)
	if status != http.StatusOK || v["receiver_mode"] != store.WebhookOK || ep["url"] != e.hooks+"/hooks/"+ses ||
		!strings.HasPrefix(fmt.Sprint(ep["secret"]), "whsec_") {
		t.Fatalf("webhooks: %d %v", status, v)
	}

	if status, v := e.do("POST", "/v1/webhooks/receiver", key, `{"mode":"explode"}`); status != http.StatusBadRequest {
		t.Errorf("unknown mode: %d %v", status, v)
	}
	if res, err := http.Post(e.hooks+"/hooks/ses_nobody", "application/json", strings.NewReader(`{}`)); err != nil || res.StatusCode != http.StatusGone {
		t.Errorf("unknown session: %v %v", res, err)
	} else {
		res.Body.Close()
	}

	// fail: answered 500 and not acted on, until the receiver is fixed.
	e.mode(key, store.WebhookFail)
	ev := e.event(ses, e.pay(key, 1_000, payment.ScenarioOK), store.EventSucceeded)
	e.waitFor("two failed attempts", func() bool { return count(e.receipts(ses, ev.PublicID), webhook.Failed) >= 2 })
	e.mode(key, store.WebhookOK)
	rs := e.receipts(ses, ev.PublicID)
	e.waitFor("the delivery", func() bool { return e.delivery(ses, rs[0].WebhookID).State == "succeeded" })
	rs = e.receipts(ses, ev.PublicID)
	last := rs[len(rs)-1]
	if count(rs, webhook.Processed) != 1 || last.Outcome != webhook.Processed || last.Answer == nil || *last.Answer != 200 || !last.Verified {
		t.Fatalf("fail then ok: %+v", rs)
	}
	for _, r := range rs[:len(rs)-1] {
		if r.Outcome != webhook.Failed || *r.Answer != 500 || !r.Verified || r.WebhookID != last.WebhookID {
			t.Fatalf("fail then ok: %+v", rs)
		}
	}

	// hang: acted on at once; relay times out and sends it again, and the
	// receiver knows it.
	e.mode(key, store.WebhookHang)
	ev = e.event(ses, e.pay(key, 2_000, payment.ScenarioOK), store.EventSucceeded)
	e.waitFor("a duplicate", func() bool { return count(e.receipts(ses, ev.PublicID), webhook.Duplicate) >= 1 })
	e.mode(key, store.WebhookOK)
	rs = e.receipts(ses, ev.PublicID)
	e.waitFor("the delivery", func() bool { return e.delivery(ses, rs[0].WebhookID).State == "succeeded" })
	rs = e.receipts(ses, ev.PublicID)
	last = rs[len(rs)-1]
	if count(rs, webhook.Processed) != 1 || rs[0].Outcome != webhook.Processed || rs[0].Answer != nil ||
		last.Outcome != webhook.Duplicate || last.Answer == nil || *last.Answer != 200 {
		t.Fatalf("hang then ok: %+v", rs)
	}
	d := e.delivery(ses, rs[0].WebhookID)
	if d.Attempts[0].Status != 0 || d.Attempts[0].Error == "" {
		t.Errorf("a hung attempt should time out: %+v", d.Attempts[0])
	}

	// A delivery that gives up stays dead until resent.
	e.mode(key, store.WebhookFail)
	ev = e.event(ses, e.pay(key, 3_000, payment.ScenarioDeclined), store.EventFailed)
	e.waitFor("a failed attempt", func() bool { return len(e.receipts(ses, ev.PublicID)) > 0 })
	webhookID := e.receipts(ses, ev.PublicID)[0].WebhookID
	e.waitFor("the delivery to give up", func() bool { return e.delivery(ses, webhookID).State == "dead" })
	dead := e.delivery(ses, webhookID)
	if n := len(dead.Attempts); n != len(testHooks.Policy.Schedule)+1 {
		t.Errorf("%d attempts before giving up", n)
	}
	alive := e.delivery(ses, last.WebhookID)
	if status, v := e.do("POST", "/v1/webhooks/deliveries/"+strconv.FormatInt(alive.ID, 10)+"/resend", key, ""); status != http.StatusConflict {
		t.Errorf("resend a delivered one: %d %v", status, v)
	}
	key2, ses2 := e.open()
	if status, v := e.do("POST", "/v1/webhooks/deliveries/"+strconv.FormatInt(dead.ID, 10)+"/resend", key2, ""); status != http.StatusNotFound {
		t.Errorf("resend another session's: %d %v", status, v)
	}
	e.mode(key, store.WebhookOK)
	if status, v := e.do("POST", "/v1/webhooks/deliveries/"+strconv.FormatInt(dead.ID, 10)+"/resend", key, ""); status != http.StatusOK {
		t.Fatalf("resend: %d %v", status, v)
	}
	e.waitFor("the resent delivery", func() bool { return e.delivery(ses, webhookID).State == "succeeded" })

	// One session's broken receiver opens only its own circuit.
	e.mode(key2, store.WebhookFail)
	ev2 := e.event(ses2, e.pay(key2, 4_000, payment.ScenarioOK), store.EventSucceeded)
	e.waitFor("the circuit to open", func() bool {
		ep, err := e.hub.Endpoint(context.Background(), e.endpointID(ses2))
		return err == nil && ep.ConsecutiveFailures >= testHooks.Breaker.Threshold
	})
	start := time.Now()
	ev = e.event(ses, e.pay(key, 5_000, payment.ScenarioOK), store.EventSucceeded)
	e.waitFor("the healthy session's event", func() bool { return count(e.receipts(ses, ev.PublicID), webhook.Processed) == 1 })
	if rs := e.receipts(ses, ev.PublicID); len(rs) != 1 || time.Since(start) > 3*time.Second {
		t.Errorf("healthy session: %+v after %s", rs, time.Since(start))
	}
	e.mode(key2, store.WebhookOK)
	webhookID = e.receipts(ses2, ev2.PublicID)[0].WebhookID
	e.waitFor("the broken session's delivery to end", func() bool { return e.delivery(ses2, webhookID).State != "pending" })
	if d := e.delivery(ses2, webhookID); d.State == "dead" {
		if status, v := e.do("POST", "/v1/webhooks/deliveries/"+strconv.FormatInt(d.ID, 10)+"/resend", key2, ""); status != http.StatusOK {
			t.Fatalf("resend: %d %v", status, v)
		}
	}

	// A request not signed with the session's secret is turned away.
	req, _ := http.NewRequest("POST", e.hooks+"/hooks/"+ses, strings.NewReader(`{"type":"payment.succeeded","data":{"id":"evt_forged"}}`))
	req.Header.Set("webhook-id", "msg_forged")
	req.Header.Set("webhook-timestamp", strconv.FormatInt(time.Now().Unix(), 10))
	req.Header.Set("webhook-signature", "v1,c2lnbmF0dXJl")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if rs := e.receipts(ses, "evt_forged"); res.StatusCode != http.StatusUnauthorized || len(rs) != 1 || rs[0].Outcome != webhook.Rejected ||
		rs[0].Verified || rs[0].VerifyError == nil {
		t.Errorf("forged: %d %+v", res.StatusCode, rs)
	}

	e.checkBooks()

	// Closing a session removes its endpoint, deliveries and inbox.
	endpoint := e.endpointID(ses)
	ctx := context.Background()
	if _, err := e.pool.Exec(ctx, `UPDATE settle_sessions SET expires_at = now() - interval '1 hour' WHERE id = $1`, ses); err != nil {
		t.Fatal(err)
	}
	if closed, err := e.sb.Close(ctx, ses); err != nil || !closed {
		t.Fatalf("close: %v %v", closed, err)
	}
	var deliveries, inbox int
	if err := e.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM relay_deliveries WHERE endpoint_id = $1),
		(SELECT count(*) FROM settle_webhook_inbox WHERE session_id = $2)`, endpoint, ses).Scan(&deliveries, &inbox); err != nil {
		t.Fatal(err)
	}
	eps, err := e.hub.Endpoints(ctx)
	if _, left := eps[endpoint]; err != nil || left || deliveries != 0 || inbox != 0 {
		t.Errorf("after close: endpoint left %v (%v), %d deliveries, %d receipts", left, err, deliveries, inbox)
	}
	if rep := e.reconcile(); !rep.Clean || len(rep.Findings) != 0 {
		t.Errorf("after close: %+v", rep)
	}
}
