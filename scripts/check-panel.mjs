// Browser check of settle's sandbox panel (scripts/dev.sh, on :8089) with
// Chrome's DevTools protocol and Node's stdlib only. It opens a session,
// pays and repeats the request under the same Idempotency-Key, runs every
// fault (bank timeout, ledger leader killed mid-payment, the same request
// twice at once, a reused key, a failing webhook receiver), reconciles, and
// checks the verdict: books balanced, no hold left, every payment settled,
// reconciliation clean. No overflow at 400 px or on desktop, no console or
// CSP errors. Screenshots go to $ARTIFACTS (.artifacts).
//
//   node scripts/check-panel.mjs            SETTLE_URL=http://localhost:8089
import {spawn} from 'node:child_process';
import {mkdtemp, readFile, writeFile, mkdir} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import assert from 'node:assert/strict';

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
const profile = await mkdtemp(join(tmpdir(), 'settle-panel-'));
const chrome = process.env.CHROME_BIN || 'C:/Program Files/Google/Chrome/Application/chrome.exe';
const browser = spawn(chrome, ['--headless=new', '--disable-gpu', '--disable-background-networking', '--no-first-run', '--no-default-browser-check',
  '--remote-debugging-port=0', `--user-data-dir=${profile}`], {windowsHide: true, stdio: 'ignore'});
const base = process.env.SETTLE_URL || 'http://localhost:8089';
const out = process.env.ARTIFACTS || '.artifacts';
let ws;
try {
  await mkdir(out, {recursive: true});
  let port;
  for (let i = 0; i < 100; i++) {
    try { port = Number((await readFile(join(profile, 'DevToolsActivePort'), 'utf8')).split('\n')[0]); break; } catch { await sleep(100); }
  }
  assert(port, 'Chrome did not expose DevTools');
  const target = await fetch(`http://127.0.0.1:${port}/json/new?about:blank`, {method: 'PUT'}).then(r => r.json());
  ws = new WebSocket(target.webSocketDebuggerUrl);
  await new Promise((resolve, reject) => { ws.addEventListener('open', resolve, {once: true}); ws.addEventListener('error', reject, {once: true}); });
  let seq = 0;
  const pending = new Map(), errors = [];
  ws.addEventListener('message', event => {
    const msg = JSON.parse(event.data);
    if (msg.id) { const item = pending.get(msg.id); if (item) { pending.delete(msg.id); msg.error ? item.reject(new Error(JSON.stringify(msg.error))) : item.resolve(msg.result); } }
    if (msg.method === 'Runtime.exceptionThrown') errors.push(msg.params.exceptionDetails.text + ' ' + JSON.stringify(msg.params.exceptionDetails.exception?.description || ''));
    if (msg.method === 'Runtime.consoleAPICalled' && msg.params.type === 'error') errors.push(JSON.stringify(msg.params.args.map(a => a.value)));
    // A 4xx the page asked for on purpose (409, 422, 429) is logged by Chrome as a failed resource; those are expected.
    if (msg.method === 'Log.entryAdded' && msg.params.entry.level === 'error' && !/status of (409|422|429)/.test(msg.params.entry.text)) errors.push(msg.params.entry.text + ' ' + (msg.params.entry.url || ''));
  });
  const send = (method, params = {}) => new Promise((resolve, reject) => { const id = ++seq; pending.set(id, {resolve, reject}); ws.send(JSON.stringify({id, method, params})); });
  await send('Runtime.enable'); await send('Log.enable'); await send('Page.enable');
  const evaluate = async expression => {
    const result = await send('Runtime.evaluate', {expression, returnByValue: true, awaitPromise: true});
    if (result.exceptionDetails) throw new Error(JSON.stringify(result.exceptionDetails));
    return result.result.value;
  };
  const text = sel => `(document.querySelector(${JSON.stringify(sel)})||{innerText:""}).innerText`;
  const until = async (expression, timeout = 15000, what = expression) => {
    const end = Date.now() + timeout;
    while (Date.now() < end) { if (await evaluate(expression)) return; await sleep(150); }
    throw new Error(`Timed out: ${what}\nresult: ${await evaluate(text('#fault-result'))}\nresponse: ${await evaluate(text('#res-body'))}`);
  };
  const width = async w => send('Emulation.setDeviceMetricsOverride', {width: w, height: 900, deviceScaleFactor: 1, mobile: false});
  const go = async (url, ready = 'true') => { await send('Page.navigate', {url}); await until(`document.readyState==="complete" && ${ready}`); };
  const noOverflow = async what => assert(await evaluate('document.documentElement.scrollWidth<=document.documentElement.clientWidth'), `${what} overflows`);
  const screenshot = async name => {
    const metrics = await send('Page.getLayoutMetrics');
    const shot = await send('Page.captureScreenshot', {format: 'png', captureBeyondViewport: true,
      clip: {x: 0, y: 0, width: metrics.cssContentSize.width, height: metrics.cssContentSize.height, scale: 1}});
    await writeFile(join(out, name), Buffer.from(shot.data, 'base64'));
  };
  const click = async sel => evaluate(`document.querySelector(${JSON.stringify(sel)}).click()`);
  const rows = '[...document.querySelectorAll("#pay-list tbody tr")]';
  const statusOf = scenario => `(${rows}.find(r=>r.children[2].innerText===${JSON.stringify(scenario)})||{children:[0,0,0,{innerText:""}]}).children[3].innerText`;
  const timeline = text('#pd-timeline');

  // Before a session: the notice, the start button, no card fields anywhere.
  await width(400);
  await go(base + '/', 'document.getElementById("open")');
  assert((await evaluate(text('.notice'))).includes('play money'), 'no sandbox notice');
  assert(await evaluate('![...document.querySelectorAll("input,textarea")].some(i=>/card|cvc|cvv|expir/i.test(i.id+i.name+i.placeholder))'), 'a card field exists');
  await noOverflow('start page at 400px');
  await screenshot('panel-start-400.png');

  // Open a session; pay; send the same request again: replayed, one payment.
  await click('#open');
  await until('!document.getElementById("app").hidden && document.getElementById("ses-id").innerText.startsWith("ses_")');
  await until(`document.querySelector("#sum-value").innerText.startsWith("0")`, 10000, 'ledger shown balanced');
  await click('#req button[type=submit]');
  await until(`${text('#res-status')}.startsWith("201")`);
  await until(`${statusOf('ok')}==="succeeded"`, 15000, 'first payment succeeded');
  await until(`${timeline}.includes("captured")`, 5000, 'timeline shows the capture');
  await click('#req button[type=submit]');
  await until(`${text('#res-status')}.includes("Idempotent-Replayed")`, 5000, 'repeat replayed');
  assert.equal(await evaluate(`${rows}.length`), 1, 'the repeated request made a second payment');
  assert((await evaluate(text('#curl'))).includes('Idempotency-Key: key_'), 'curl lacks the key');
  await noOverflow('panel at 400px');
  await screenshot('panel-paid-400.png');

  // The bank times out: settle asks it and finds the charge.
  await click('[data-fault="timeout"]');
  await until(`${statusOf('bank_timeout')}==="succeeded"`, 20000, 'bank_timeout payment succeeded');
  await until(`${timeline}.includes("bank_no_answer") && ${timeline}.includes("bank_status_checked")`, 5000, 'timeout timeline');

  // Kill the ledger's leader mid-payment: a new leader, the payment settles.
  const oldLeader = await evaluate(text('#lead'));
  await click('[data-fault="leader"]');
  await until(`${text('#fault-result')}.includes("Killed node")`, 10000, 'leader killed');
  await until('document.querySelector(\'.node[data-down="true"]\')', 5000, 'a node shown down');
  await screenshot('panel-killed-400.png');
  await until(`${statusOf('bank_slow')}==="succeeded"`, 20000, 'payment survives the kill');
  await until(`${text('#lead')}.startsWith("leader") && ${text('#lead')}!==${JSON.stringify(oldLeader)}`, 10000, 'a new leader');
  assert(await evaluate('document.querySelector(\'[data-fault="leader"]\').disabled'), 'the kill button is not cooling down');
  await until('!document.querySelector(\'.node[data-down="true"]\')', 20000, 'killed node back');

  // The same request twice at once, then a reused key.
  await click('[data-fault="twice"]');
  await until(`document.getElementById("fault-result").dataset.kind==="ok" && ${text('#fault-result')}.includes("one payment")`, 10000, 'twice: one payment');
  await click('[data-fault="reuse"]');
  await until(`${text('#fault-result')}.includes("422")`, 10000, 'reused key refused');

  // A failing receiver: retries, then delivered once it is fixed.
  await click('[data-fault="hooks"]');
  await until('document.querySelector(\'#wh-modes [data-mode="fail"]\').getAttribute("aria-pressed")==="true"', 5000, 'receiver failing');
  await until('document.querySelectorAll(\'#wh-deliveries .attempt[data-o="retry"]\').length>=2', 20000, 'retries shown');
  await screenshot('panel-hooks-400.png');
  await evaluate('[...document.querySelectorAll("#fault-result button")].find(b=>b.innerText.includes("Fix")).click()');
  await until('document.querySelector(\'#wh-modes [data-mode="ok"]\').getAttribute("aria-pressed")==="true"', 5000, 'receiver fixed');
  await until('[...document.querySelectorAll("#wh-deliveries li")].every(li=>li.innerText.includes("succeeded"))', 30000, 'every delivery succeeded');
  await until(`[...document.querySelectorAll("#wh-received tbody tr")].every(r=>r.innerText.includes("verified"))`, 5000, 'signatures verified');

  // Every payment settled; reconcile until a run is allowed; the verdict holds.
  await until(`${rows}.every(r=>!/processing|refunding|requires/.test(r.children[3].innerText)) || ${rows}.filter(r=>/requires/.test(r.children[3].innerText)).length===1`, 20000, 'payments settled');
  for (let i = 0; ; i++) {
    await click('#reconcile');
    await sleep(1200);
    if ((await evaluate(text('#rec-hint'))).startsWith('Clean')) break;
    assert(i < 15, 'reconciliation never came back clean: ' + await evaluate(text('#rec-hint')) + ' ' + await evaluate(text('#report')));
    await sleep(2000);
  }
  await until('[...document.querySelectorAll("#verdict li")].every(li=>li.dataset.ok==="true")', 10000, 'verdict all good');
  assert.equal(await evaluate(text('#sum-value')), '0 ✓', 'ledger does not balance');
  await noOverflow('panel at 400px after the faults');
  await screenshot('panel-verdict-400.png');

  await width(1200);
  await sleep(500);
  await noOverflow('panel at 1200px');
  await screenshot('panel-desktop.png');

  // A reload keeps the session.
  const ses = await evaluate(text('#ses-id'));
  await go(base + '/', `document.getElementById("ses-id").innerText===${JSON.stringify(ses)}`);

  assert.deepEqual(errors, [], 'browser errors');
  console.log('PASS: settle panel in the browser (400 px and desktop, idempotent repeat, every fault, clean reconciliation, no errors)');
} finally {
  try { ws?.close(); } catch {}
  browser.kill();
}
