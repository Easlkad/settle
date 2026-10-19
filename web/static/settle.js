// settle's sandbox panel: a client of the public API under /v1/, nothing
// more. Every request a visitor causes goes through api() and is listed with
// its curl equivalent; the background refreshes are left out of that list.
"use strict";

(() => {
  const $ = (id) => document.getElementById(id);
  const body = document.body;
  const FAULTS = body.dataset.faults === "true";
  const ORIGIN = location.origin;
  const STORE = "settle.session";

  // h builds an element: h("td", {class: "num"}, "12.00", child...).
  function h(tag, attrs, ...children) {
    const el = document.createElement(tag);
    for (const [k, v] of Object.entries(attrs || {})) {
      if (v === undefined || v === null || v === false) continue;
      if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
      else if (k === "text") el.textContent = v;
      else el.setAttribute(k, v === true ? "" : v);
    }
    for (const c of children.flat()) {
      if (c !== undefined && c !== null && c !== false) el.append(c instanceof Node ? c : String(c));
    }
    return el;
  }
  const fill = (el, ...children) => { el.replaceChildren(...children.flat().filter((c) => c !== null && c !== undefined && c !== false)); };
  const status = (s, label) => h("span", { class: "status", "data-s": s }, label || s.replaceAll("_", " "));

  function credits(minor) {
    const n = Number(minor) || 0;
    const sign = n < 0 ? "−" : "";
    const abs = Math.abs(n);
    const whole = Math.floor(abs / 100).toString().replace(/\B(?=(\d{3})+(?!\d))/g, ",");
    return sign + whole + "." + String(abs % 100).padStart(2, "0");
  }
  const clock = (t) => new Date(t).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
  function since(from, to) {
    const ms = new Date(to) - new Date(from);
    return ms < 1000 ? `+${ms} ms` : `+${(ms / 1000).toFixed(1)} s`;
  }
  const newKey = () => "key_" + Array.from(crypto.getRandomValues(new Uint8Array(9)), (b) => b.toString(16).padStart(2, "0")).join("");
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

  // Session

  let session = null; // {id, api_key, expires_at, ...}
  function loadSession() {
    try {
      const s = JSON.parse(sessionStorage.getItem(STORE) || "null");
      if (s && s.api_key && new Date(s.expires_at) > new Date()) return s;
    } catch (_) { /* storage unavailable: no session to restore */ }
    return null;
  }
  function saveSession(s) {
    try { s ? sessionStorage.setItem(STORE, JSON.stringify(s)) : sessionStorage.removeItem(STORE); } catch (_) { /* kept in memory only */ }
  }

  // The API

  const log = []; // newest first: {method, path, key, body, status, replayed, curl}

  function curlFor(method, path, key, json) {
    const lines = [`curl -X ${method} ${ORIGIN}${path}`];
    if (path !== "/v1/sessions") lines.push(`  -H "Authorization: Bearer $SETTLE_KEY"`);
    if (key) lines.push(`  -H "Idempotency-Key: ${key}"`);
    if (json !== undefined && json !== "") {
      lines.push(`  -H "Content-Type: application/json"`);
      lines.push(`  -d '${json.replaceAll("'", "'\\''")}'`);
    }
    return lines.join(" \\\n");
  }

  // api sends a request. opts: {body (string), key, quiet}. Quiet requests
  // (refreshes) are not logged. It resolves to {status, headers, data}.
  async function api(method, path, opts = {}) {
    const headers = {};
    if (session && path !== "/v1/sessions") headers.Authorization = "Bearer " + session.api_key;
    if (opts.key) headers["Idempotency-Key"] = opts.key;
    if (opts.body !== undefined && opts.body !== "") headers["Content-Type"] = "application/json";
    let res, data = null;
    try {
      res = await fetch(path, { method, headers, body: method === "GET" ? undefined : opts.body, cache: "no-store", credentials: "omit" });
      const text = await res.text();
      try { data = text ? JSON.parse(text) : null; } catch (_) { data = { raw: text }; }
    } catch (err) {
      res = { status: 0, headers: new Headers() };
      data = { error: { type: "network", code: "network_error", message: "the request did not reach the server" } };
    }
    const out = { status: res.status, headers: res.headers, data, replayed: res.headers.get("Idempotent-Replayed") === "true" };
    if (!opts.quiet) {
      log.unshift({ method, path, key: opts.key, body: opts.body, status: out.status, replayed: out.replayed, data, curl: curlFor(method, path, opts.key, opts.body) });
      log.length = Math.min(log.length, 12);
      renderLog();
    }
    const code = data && data.error && data.error.code;
    if (out.status === 401 && session && (code === "session_expired" || code === "invalid_api_key")) endSession();
    return out;
  }

  function showResponse(r) {
    fill($("res-status"), `${r.status || "no answer"}`, r.replayed ? h("span", { class: "status", "data-s": "duplicate" }, "Idempotent-Replayed") : null);
    $("res-body").textContent = r.data === null ? "(empty)" : JSON.stringify(r.data, null, 2);
  }

  function renderLog() {
    fill($("log"), log.map((e, i) => h("li", {},
      h("span", { class: e.status >= 200 && e.status < 300 ? "ok" : "bad" }, e.status || "—"),
      h("code", {}, e.method),
      h("span", { class: "path mono" }, e.path),
      e.replayed ? h("span", { class: "status", "data-s": "duplicate" }, "replayed") : null,
      h("button", { type: "button", class: "link", onclick: () => { $("curl").textContent = e.curl; showResponse(e); } }, "show"),
    )));
  }

  // The console

  const lastPayment = (pred) => payments.find(pred);
  const templates = [
    { label: "Create & confirm", fn: () => ({ method: "POST", path: "/v1/payments", key: newKey(), body: { amount: 2500, scenario: "ok", description: "Coffee beans", confirm: true } }) },
    { label: "Create only", fn: () => ({ method: "POST", path: "/v1/payments", key: newKey(), body: { amount: 1200, scenario: "ok", description: "Tea" } }) },
    { label: "Confirm", fn: () => { const p = lastPayment((p) => p.status === "requires_confirmation"); return { method: "POST", path: `/v1/payments/${p ? p.id : "pay_..."}/confirm`, key: newKey(), body: "" }; } },
    { label: "Refund", fn: () => { const p = lastPayment((p) => p.status === "succeeded" && !p.refund_requested_at); return { method: "POST", path: `/v1/payments/${p ? p.id : "pay_..."}/refund`, key: newKey(), body: "" }; } },
    { label: "Get payment", fn: () => ({ method: "GET", path: `/v1/payments/${selected || (payments[0] && payments[0].id) || "pay_..."}` }) },
    { label: "Balance", fn: () => ({ method: "GET", path: "/v1/balance" }) },
    { label: "Events", fn: () => ({ method: "GET", path: "/v1/events" }) },
    { label: "Ledger", fn: () => ({ method: "GET", path: "/v1/ledger" }) },
  ];

  function setForm(t) {
    $("req-method").value = t.method;
    $("req-path").value = t.path;
    $("req-key").value = t.key || "";
    $("req-body").value = typeof t.body === "object" ? JSON.stringify(t.body, null, 2) : (t.body || "");
    updateCurl();
    $("req-hint").textContent = "";
  }
  function formRequest() {
    const method = $("req-method").value;
    return { method, path: $("req-path").value.trim(), key: $("req-key").value.trim(), body: method === "GET" ? undefined : $("req-body").value.trim() };
  }
  function updateCurl() {
    const r = formRequest();
    $("curl").textContent = curlFor(r.method, r.path, r.key, r.body);
  }

  async function sendForm(ev) {
    ev.preventDefault();
    const r = formRequest();
    if (!r.path.startsWith("/v1/")) {
      $("req-hint").textContent = "The path must start with /v1/.";
      return;
    }
    const res = await api(r.method, r.path, { key: r.key || undefined, body: r.body });
    showResponse(res);
    $("req-hint").textContent = res.replayed ? "Same key, same answer: nothing ran twice." :
      (r.key && r.method === "POST" && res.status < 300 ? "Send it again: the key is kept." : "");
    const id = res.data && res.data.id;
    if (typeof id === "string" && id.startsWith("pay_")) selected = id;
    refresh(true);
  }

  // Refreshing

  let payments = [];
  let selected = null;
  let ledger = null;
  let hooks = null;
  let report = null;
  let tick = 0;
  let timer = null;

  // busy is true while something is moving: refresh faster then.
  function busy() {
    return payments.some((p) => p.status === "processing" || p.refund_requested_at) ||
      (hooks && hooks.deliveries.some((d) => d.state === "pending")) ||
      (ledger && ledger.nodes.some((n) => !n.reachable || (n.process && n.process.state !== "running")));
  }

  async function refresh(now) {
    if (!session) return;
    clearTimeout(timer);
    const all = now || tick % 3 === 0 || busy();
    const jobs = [api("GET", "/v1/payments?limit=50", { quiet: true }).then((r) => { if (r.status === 200) payments = r.data.data; })];
    if (all) {
      jobs.push(api("GET", "/v1/ledger", { quiet: true }).then((r) => {
        if (r.status !== 200) return;
        ledger = r.data;
        // Visitors share the cooldown: show the one someone else started too.
        if (ledger.leader_kill_ready_at) cooldownUntil = Math.max(cooldownUntil, Date.parse(ledger.leader_kill_ready_at));
      }));
      jobs.push(api("GET", "/v1/webhooks", { quiet: true }).then((r) => { if (r.status === 200) hooks = r.data; }));
      jobs.push(api("GET", "/v1/session", { quiet: true }).then((r) => { if (r.status === 200) Object.assign(session, r.data); }));
    }
    if (tick % 8 === 0 || now) jobs.push(api("GET", "/v1/reconciliation", { quiet: true }).then((r) => { if (r.status === 200) report = r.data; }));
    await Promise.all(jobs);
    if (!session) return;
    if (!selected && payments.length) selected = payments[0].id;
    let detail = null;
    if (selected) {
      const r = await api("GET", "/v1/payments/" + encodeURIComponent(selected), { quiet: true });
      if (r.status === 200) detail = r.data;
    }
    tick++;
    render(detail);
    if (session) timer = setTimeout(refresh, document.hidden ? 10000 : 1500);
  }
  document.addEventListener("visibilitychange", () => { if (!document.hidden) refresh(); });

  function render(detail) {
    renderSession();
    renderPayments(detail);
    if (ledger) renderLedger();
    if (hooks) renderHooks();
    renderVerdict();
    renderReport();
  }

  function renderSession() {
    $("ses-id").textContent = session.id;
    $("ses-key").textContent = keyShown ? session.api_key : session.api_key.slice(0, 13) + "…";
    $("key-show").textContent = keyShown ? "hide" : "show";
    const left = Math.max(0, new Date(session.expires_at) - new Date());
    $("ses-left").textContent = `${Math.floor(left / 60000)} min ${Math.floor(left / 1000) % 60} s`;
    $("ses-used").textContent = `${session.payments_used} of ${session.payments_limit}`;
  }

  // Payments

  function renderPayments(detail) {
    $("pay-empty").hidden = payments.length > 0;
    fill($("pay-list").tBodies[0], payments.map((p) => h("tr", {
      class: "pick", "aria-selected": String(p.id === selected), tabindex: "0",
      onclick: () => { selected = p.id; refresh(true); },
      onkeydown: (e) => { if (e.key === "Enter") { selected = p.id; refresh(true); } },
    },
    h("td", {}, h("code", {}, p.id)),
    h("td", { class: "num" }, credits(p.amount)),
    h("td", {}, p.scenario),
    h("td", {}, status(p.refund_requested_at ? "refunding" : p.status)))));

    $("pay-detail").hidden = !detail;
    if (!detail) return;
    $("pd-id").textContent = detail.id;
    fill($("pd-status"), status(detail.refund_requested_at ? "refunding" : detail.status));
    const why = [detail.failure_code && `failed: ${detail.failure_code}`, detail.refund_failure_code && `last refund failed: ${detail.refund_failure_code}`].filter(Boolean).join(" · ");
    $("pd-summary").textContent = `${credits(detail.amount)} credits · scenario ${detail.scenario}${detail.description ? " · " + detail.description : ""}${why ? " · " + why : ""}`;
    const actions = [];
    if (detail.status === "requires_confirmation") actions.push(h("button", { type: "button", onclick: () => act("POST", `/v1/payments/${detail.id}/confirm`) }, "Confirm"));
    if (detail.status === "succeeded" && !detail.refund_requested_at) actions.push(h("button", { type: "button", onclick: () => act("POST", `/v1/payments/${detail.id}/refund`) }, "Refund"));
    fill($("pd-actions"), actions);
    const start = detail.timeline.length ? detail.timeline[0].at : detail.created_at;
    fill($("pd-timeline"), detail.timeline.map((s) => h("li", { "data-kind": stepKind(s.step) },
      h("span", { class: "step" }, s.step),
      h("span", { class: "when" }, since(start, s.at)),
      h("span", { class: "why" }, describeStep(s)))));
  }

  function stepKind(step) {
    if (/released|reversed|failed|declined|refused/.test(step)) return "bad";
    if (/no_answer|status_checked|reconciled/.test(step)) return "warn";
    if (/^(captured|refunded|bank_approved|bank_refunded)$/.test(step)) return "ok";
    return "";
  }

  const stepText = {
    created: "Payment created; nothing moves until it is confirmed.",
    confirmed: "Confirmed. The saga was queued in the same transaction, so it runs exactly when this commits.",
    saga_started: "The saga picked the payment up.",
    hold_placed: "Reserved in the ledger: a pending transfer customer → bank. The money cannot be spent twice.",
    hold_refused: "The ledger refused the reservation: the customer cannot cover it. The bank is never called.",
    bank_approved: "The bank charged the customer.",
    bank_declined: "The bank declined the charge.",
    bank_no_answer: "The bank did not answer in time. Did it charge? Unknown, so settle asks it.",
    bank_status_checked: "settle asked the bank what it has under this payment's reference; that answer is definite.",
    captured: "Posted: the hold becomes final, the merchant gets the amount less the fee.",
    hold_released: "Compensation: the reservation is voided; the customer's money is free again.",
    bank_reversed: "Compensation: the bank charge is refunded.",
    failed: "The payment failed, after its compensations ran.",
    refund_requested: "Refund requested. The refund saga was queued in the same transaction.",
    refund_started: "The refund saga picked it up.",
    refund_hold_placed: "Reserved from the merchant's balance: pending transfer merchant → bank.",
    refund_hold_refused: "The merchant's balance cannot cover the refund.",
    bank_refunded: "The bank refunded the customer. From here the refund only goes forward.",
    bank_refund_declined: "The bank declined the refund.",
    refund_hold_released: "Compensation: the refund's reservation is voided.",
    refund_failed: "The refund failed; the payment stays succeeded and can be refunded again.",
    refund_reconciled: "The reconciler found a refund the bank made and recorded it.",
    refunded: "Refunded: the customer has the amount back.",
  };
  function describeStep(s) {
    const text = stepText[s.step] || "";
    return [text, s.detail].filter(Boolean).join(" ");
  }

  async function act(method, path) {
    const res = await api(method, path, { key: newKey(), body: "" });
    showResponse(res);
    refresh(true);
  }

  // Ledger

  const accountNames = { customer: "Customer", merchant: "Merchant", bank: "Bank clearing (shared)", fees: "Fees (shared)" };
  function renderLedger() {
    fill($("balances"), ledger.accounts.map((a) => h("div", { class: "balance card" },
      h("span", { class: "label" }, accountNames[a.account] || a.account),
      h("b", {}, credits(a.balance)),
      h("span", { class: "muted small" }, a.pending_out || a.pending_in ? `pending −${credits(a.pending_out)} / +${credits(a.pending_in)}` : "nothing pending"),
      a.account === "customer" || a.account === "merchant" ? h("span", { class: "muted small" }, `available ${credits(a.available)}`) : null)));
    const t = ledger.totals;
    const balanced = t.sum === 0 && t.debits_pending === t.credits_pending;
    const sum = $("sum");
    sum.dataset.ok = String(balanced);
    $("sum-value").textContent = (balanced ? "0 ✓" : credits(t.sum) + " ✗");
    $("sum-detail").textContent = `${t.accounts} accounts, ${t.transfers} transfers, ${t.open} open holds; debits ${credits(t.debits_posted)} = credits ${credits(t.credits_posted)}`;
    fill($("lead"), ledger.leader ? `leader: node ${ledger.leader}, term ${ledger.term}` : "no leader right now: an election is under way");
    fill($("nodes"), ledger.nodes.map(renderNode));
    fill($("transfers").tBodies[0], ledger.transfers.map((x) => h("tr", {},
      h("td", {}, h("code", {}, x.id)),
      h("td", { class: "wrap-cell" }, x.kind === "post" || x.kind === "void" ? h("span", { class: "muted" }, `${x.kind} of ${x.pending_id}`) : `${x.debit} → ${x.credit}`),
      h("td", { class: "num" }, credits(x.amount)),
      h("td", {}, x.kind === "pending" ? status(x.state === "open" ? "pending" : x.state, `pending, ${x.state}`) : x.kind),
      h("td", { class: "wrap-cell muted" }, x.note || ""))));
  }

  function renderNode(n) {
    const p = n.process;
    const down = !n.reachable || (p && p.state !== "running");
    let proc = null;
    if (p && p.state !== "running") {
      const back = p.restartAt ? Math.max(0, Math.ceil((p.restartAt - Date.now()) / 1000)) : null;
      proc = h("span", { class: "small bad" }, `${p.state}${back !== null ? `, back in ${back} s` : ""}`);
    } else if (p) {
      proc = h("span", { class: "small muted" }, `pid ${p.pid}, restarts ${p.restarts}`);
    }
    return h("div", { class: "node card", "data-lead": String(ledger.leader === n.id), "data-down": String(down) },
      h("header", {}, h("strong", {}, `node ${n.id}`), status(n.reachable ? n.state : (p && p.state !== "running" ? p.state : "down"))),
      n.reachable ? h("span", { class: "small" }, `term ${n.term} · commit ${n.commit} · applied ${n.applied}`) : h("span", { class: "small muted" }, "not answering"),
      proc);
  }

  // Webhooks

  function renderHooks() {
    const ep = hooks.endpoint;
    fill($("wh-endpoint"),
      h("dt", {}, "endpoint"), h("dd", {}, h("code", {}, ep.url)),
      h("dt", {}, "secret"), h("dd", {}, h("code", {}, ep.secret.slice(0, 10) + "…")),
      h("dt", {}, "circuit"), h("dd", {}, status(ep.circuit), ep.circuit === "open" && ep.circuit_open_until ? h("span", { class: "muted small" }, ` deliveries wait until ${clock(ep.circuit_open_until)}`) : null,
        ep.consecutive_failures ? h("span", { class: "muted small" }, ` · ${ep.consecutive_failures} failures in a row`) : null));
    for (const b of $("wh-modes").querySelectorAll("button")) b.setAttribute("aria-pressed", String(b.dataset.mode === hooks.receiver_mode));
    $("wh-none").hidden = hooks.deliveries.length > 0;
    fill($("wh-deliveries"), hooks.deliveries.map((d) => h("li", {},
      h("span", { class: "type" }, d.type),
      status(d.state),
      h("span", { class: "attempts", title: "attempts" }, d.attempts.map((a) => h("span", { class: "attempt", "data-o": a.outcome, title: `#${a.attempt} ${a.status ? "HTTP " + a.status : "no answer"} ${a.duration_ms} ms${a.error ? " · " + a.error : ""}` }))),
      h("span", { class: "muted small" }, `${d.attempts.length} attempt${d.attempts.length === 1 ? "" : "s"}`),
      d.next_attempt_at ? h("span", { class: "next" }, `next ${clock(d.next_attempt_at)}`) : null,
      d.state === "dead" ? h("button", { type: "button", class: "link", onclick: () => act("POST", `/v1/webhooks/deliveries/${d.id}/resend`) }, "resend") : null)));
    fill($("wh-received").tBodies[0], hooks.received.map((r) => h("tr", {},
      h("td", {}, h("code", {}, r.event_type)),
      h("td", {}, r.signature_verified ? h("span", { class: "ok" }, "verified") : h("span", { class: "bad", title: r.verify_error || "" }, "invalid")),
      h("td", {}, status(r.outcome), r.answer ? h("span", { class: "muted small" }, ` answered ${r.answer}`) : null),
      h("td", { class: "muted" }, clock(r.received_at)))));
  }

  async function setMode(mode) {
    const res = await api("POST", "/v1/webhooks/receiver", { key: newKey(), body: JSON.stringify({ mode }) });
    showResponse(res);
    refresh(true);
  }

  // Faults

  function result(kind, ...parts) {
    const el = $("fault-result");
    el.hidden = false;
    el.dataset.kind = kind;
    fill(el, parts);
  }

  async function pay(scenario, amount, description) {
    const res = await api("POST", "/v1/payments", { key: newKey(), body: JSON.stringify({ amount, scenario, description, confirm: true }) });
    showResponse(res);
    if (res.status === 201) selected = res.data.id;
    return res;
  }

  const faults = {
    async timeout() {
      const res = await pay("bank_timeout", 1800, "Bank timeout test");
      if (res.status !== 201) return result("bad", "The payment was refused: ", errText(res));
      result("wait", "Payment ", h("code", {}, res.data.id), " is at the bank, which will charge and never answer. Watch its timeline: ",
        h("code", {}, "bank_no_answer"), ", then ", h("code", {}, "bank_status_checked"), ". It is charged once.");
    },
    async leader() {
      const res = await pay("bank_slow", 4200, "Leader kill test");
      if (res.status !== 201) return result("bad", "The payment was refused: ", errText(res));
      result("wait", "Payment ", h("code", {}, res.data.id), " started; waiting for its hold, then killing the ledger's leader…");
      const k = await api("POST", "/v1/faults/ledger-leader", { body: JSON.stringify({ payment: res.data.id }) });
      showResponse(k);
      if (k.status === 200) {
        cooldownUntil = Math.max(cooldownUntil, Date.parse(k.data.ready_at) || 0);
        result("wait", `Killed node ${k.data.killed_node}, the leader in term ${k.data.term}, right after `, h("code", {}, k.data.after_step),
          ". Watch the nodes elect a new leader while the payment carries on; the killed node restarts and catches up.");
      } else {
        result("bad", "The leader was not killed: ", errText(k), k.status === 429 ? " The payment goes ahead normally." : "");
        if (k.status === 429) cooldownUntil = Date.now() + 1000 * Number(k.headers.get("Retry-After") || 30);
      }
      refresh(true);
    },
    async twice() {
      const key = newKey();
      const req = JSON.stringify({ amount: 990, scenario: "ok", description: "Sent twice", confirm: true });
      const [a, b] = await Promise.all([api("POST", "/v1/payments", { key, body: req }), api("POST", "/v1/payments", { key, body: req })]);
      showResponse(b);
      const ids = [a, b].map((r) => r.data && r.data.id).filter(Boolean);
      if (ids.length) selected = ids[0];
      const same = ids.length === 2 && ids[0] === ids[1];
      result(same ? "ok" : "bad",
        `First answer ${a.status}${a.replayed ? " (replayed)" : ""}, second ${b.status}${b.replayed ? " (replayed)" : ""}. `,
        same ? ["Both name ", h("code", {}, ids[0]), ": one payment, charged once."] : ["Answers: ", errText(a), " / ", errText(b)]);
      refresh(true);
    },
    async reuse() {
      const key = newKey();
      const first = await api("POST", "/v1/payments", { key, body: JSON.stringify({ amount: 500, scenario: "ok", description: "Original" }) });
      const second = await api("POST", "/v1/payments", { key, body: JSON.stringify({ amount: 50000, scenario: "ok", description: "Original" }) });
      showResponse(second);
      result(second.status === 422 ? "ok" : "bad", `First request ${first.status}; same key with another amount: ${second.status}. `, errText(second));
      refresh(true);
    },
    async hooks() {
      await setMode("fail");
      await pay("ok", 700, "Webhook retry test");
      result("wait", "The receiver now answers 500. A payment was made: its payment.succeeded delivery fails and retries with backoff (2 s, 5 s, 10 s…). ",
        h("button", { type: "button", class: "link", onclick: async () => { await setMode("ok"); result("ok", "Receiver fixed: the next retry gets through, and the event is handled once."); } }, "Fix the receiver"),
        " when you have seen a few retries.");
    },
  };

  function errText(r) {
    const e = r.data && r.data.error;
    return e ? `${e.code}: ${e.message}` : String(r.status);
  }

  let cooldownUntil = 0;
  function renderVerdict() {
    const items = [];
    if (ledger) {
      const t = ledger.totals;
      items.push(h("li", { "data-ok": String(t.sum === 0 && t.debits_pending === t.credits_pending) }, `Ledger balances: credits − debits = ${credits(t.sum)}`));
      const open = ledger.transfers.filter((x) => x.kind === "pending" && x.state === "open").length;
      const moving = payments.filter((p) => p.status === "processing" || p.refund_requested_at).length;
      items.push(h("li", { "data-ok": open === 0 ? "true" : moving ? "wait" : "false" },
        open === 0 ? "No holds left open in your session" : `${open} hold${open === 1 ? "" : "s"} open, ${moving ? "payments still under way" : "with nothing under way"}`));
    }
    const settled = payments.filter((p) => p.status !== "processing" && p.status !== "requires_confirmation").length;
    items.push(h("li", { "data-ok": payments.some((p) => p.status === "processing") ? "wait" : "true" }, `${settled} of ${payments.length} payments settled`));
    if (report) {
      items.push(h("li", { "data-ok": String(report.clean && !report.other_sessions_findings) },
        `Last reconciliation (${report.trigger}, ${clock(report.finished_at)}): ${report.clean ? "clean" : `${report.open} finding${report.open === 1 ? "" : "s"} open`}`));
    }
    fill($("verdict"), items);
    const btn = document.querySelector('[data-fault="leader"]');
    const wait = Math.ceil((cooldownUntil - Date.now()) / 1000);
    if (FAULTS && btn) {
      btn.disabled = wait > 0;
      $("leader-cooldown").textContent = wait > 0 ? `Someone just did this; ready again in ${wait} s.` : "";
    }
  }

  function renderReport() {
    if (!report) return;
    const c = report.checked;
    const lines = [h("p", { class: "small muted" },
      `Run ${report.id} compared ${c.sessions} sessions, ${c.payments} payments, ${c.bank_operations} bank operations, ${c.open_transfers} open holds and ${c.ledger_accounts} ledger accounts.`)];
    if (report.findings.length) {
      lines.push(h("ul", {}, report.findings.map((f) => h("li", {},
        h("code", {}, f.kind), " ", f.detail, f.fixed ? h("span", { class: "ok" }, ` · fixed: ${f.fix}`) : h("span", { class: "bad" }, ` · open${f.fix ? ": " + f.fix : ""}`)))));
    }
    if (report.other_sessions_findings) lines.push(h("p", { class: "small muted" }, `Other sessions: ${report.other_sessions_findings} finding(s), not shown.`));
    if (report.error) lines.push(h("p", { class: "small bad" }, report.error));
    fill($("report"), lines);
  }

  async function reconcileNow() {
    const res = await api("POST", "/v1/reconciliation", { body: "" });
    showResponse(res);
    if (res.status === 200) {
      report = res.data;
      $("rec-hint").textContent = report.clean ? "Clean: payments, ledger and bank agree." : "Findings below.";
    } else {
      $("rec-hint").textContent = errText(res);
    }
    render(null);
    refresh(true);
  }

  // Starting and ending

  let keyShown = false;

  async function openSession() {
    const btns = [$("open"), $("ses-new"), $("ses-reopen")];
    btns.forEach((b) => { b.disabled = true; });
    $("start-error").hidden = true;
    session = null;
    const res = await api("POST", "/v1/sessions", { body: "" });
    btns.forEach((b) => { b.disabled = false; });
    if (res.status !== 201) {
      $("start-error").textContent = "Could not open a session: " + errText(res);
      $("start-error").hidden = false;
      return;
    }
    session = res.data;
    saveSession(session);
    payments = []; selected = null; ledger = null; hooks = null; report = null;
    showResponse(res);
    start();
  }

  function start() {
    $("start").hidden = true;
    $("ended").hidden = true;
    $("app").hidden = false;
    setForm(templates[0].fn());
    refresh(true);
  }

  function endSession() {
    session = null;
    saveSession(null);
    clearTimeout(timer);
    $("ended").hidden = false;
  }

  // Wiring

  for (const t of templates) $("templates").append(h("button", { type: "button", class: "chip", onclick: () => setForm(t.fn()) }, t.label));
  for (const b of $("scenarios").querySelectorAll("[data-scenario]")) {
    b.addEventListener("click", () => {
      try {
        const v = JSON.parse($("req-body").value || "{}");
        v.scenario = b.dataset.scenario;
        $("req-body").value = JSON.stringify(v, null, 2);
        updateCurl();
      } catch (_) { $("req-hint").textContent = "The body is not valid JSON."; }
    });
  }
  for (const id of ["req-method", "req-path", "req-key", "req-body"]) $(id).addEventListener("input", updateCurl);
  $("req").addEventListener("submit", sendForm);
  $("req-newkey").addEventListener("click", () => { $("req-key").value = newKey(); updateCurl(); });
  $("open").addEventListener("click", openSession);
  $("ses-new").addEventListener("click", openSession);
  $("ses-reopen").addEventListener("click", openSession);
  $("key-show").addEventListener("click", () => { keyShown = !keyShown; renderSession(); });
  $("key-copy").addEventListener("click", async () => {
    try { await navigator.clipboard.writeText(`export SETTLE_KEY=${session.api_key}`); $("key-copy").textContent = "copied"; } catch (_) { $("key-copy").textContent = "copy failed"; }
    setTimeout(() => { $("key-copy").textContent = "copy export"; }, 1500);
  });
  for (const b of $("wh-modes").querySelectorAll("button")) b.addEventListener("click", () => setMode(b.dataset.mode));
  for (const b of document.querySelectorAll("[data-fault]")) {
    b.addEventListener("click", async () => {
      b.disabled = true;
      try { await faults[b.dataset.fault](); } finally { b.disabled = false; renderVerdict(); }
    });
  }
  $("reconcile").addEventListener("click", reconcileNow);
  setInterval(() => { if (session) { renderSession(); renderVerdict(); if (ledger) fill($("nodes"), ledger.nodes.map(renderNode)); } }, 1000);

  session = loadSession();
  if (session) start();
})();
