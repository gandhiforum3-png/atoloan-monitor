// The page must never show, or offer to change, a different app than the one it names.
import { chromium } from 'playwright';
const B = process.env.BASE_URL || 'http://localhost:8090';
const b = await chromium.launch({ executablePath: process.env.CHROME_PATH || undefined });
let failed = 0; const check = (n, c) => { if (!c) failed++; console.log(`${c ? 'PASS' : 'FAIL'} ${n}`); };
const errs = [], json = (o) => ({ contentType: 'application/json', body: JSON.stringify(o) });
const later = (r, ms, o) => new Promise((ok) => setTimeout(ok, ms)).then(() => r.fulfill(json(o))).catch(() => {});
const page = async (hash, setup) => {
  const p = await b.newPage({ viewport: { width: 1100, height: 800 } });
  p.on('pageerror', (e) => errs.push(e.message));
  await setup(p); await p.goto(`${B}/${hash}`); await p.waitForTimeout(2500);
  return p;
};
const claude = (classification, ms = 0) => (p) => p.route('**/agent/propose', (r) => later(r, ms, { pod: 'x', namespace: 'prod', deployment: null,
  classification, confidence: 'high', finding: 'ANSWER FOR API', root_cause: '', evidence: { next_steps: [] } }));
const API = '#/overview/pod/prod/api-7d9f-def34', DB = '#/overview/pod/prod/db-0';
const go = (p, hash) => p.evaluate((h) => { location.hash = h; }, hash);

// Slow answers for the first pod, while the drawer has moved to another one.
for (const [btn, route, answer] of [['#dAskAgent', '**/agent/propose', { classification: 'CrashLoopBackOff', confidence: 'high', finding: 'ANSWER FOR API' }],
  ['#dRunL1', '**/l1/diagnose', { resolution: 'escalated', severity: 'P1', failure_class: 'X', summary: 'ANSWER FOR API', steps: [], remediations: [] }]]) {
  const p = await page(API, (q) => q.route(route, (r) => later(r, 1500, answer)));
  await p.click('#dTabs [data-dtab=fix]'); await p.click(btn);
  await go(p, DB); await p.waitForTimeout(2500);
  check(`${btn}: a late answer isn't shown on another pod`, (await p.textContent('#dTitle')) === 'db-0' && !(await p.textContent('#dDiag')).includes('ANSWER FOR API'));
  await p.close();
}
let p = await page(API, (q) => q.route('**/observe/logs?*', (r) => { const api = r.request().url().includes('def34'); return later(r, api ? 1500 : 0, { lines: [api ? 'LOG OF API' : 'log of db'] }); }));
await p.click('#dTabs [data-dtab=logs]'); await go(p, DB); await p.waitForTimeout(500);
await p.click('#dTabs [data-dtab=logs]'); await p.waitForTimeout(2200);
check('late logs aren\'t shown on another pod', (await p.textContent('#dLogs')).trim() === 'log of db');
await p.close();

// Claude's fix button knows who owns the pod.
p = await page(DB, claude('CrashLoopBackOff'));
await p.click('#dTabs [data-dtab=fix]'); await p.click('#dAskAgent'); await p.waitForTimeout(400);
await p.click('#dDiag [data-fix=restart_pod]'); await p.waitForTimeout(800);
check('a StatefulSet pod isn\'t called controller-less', (await p.textContent('#modalTitle')) === 'Restart pod');
await p.close();
p = await page(API, claude('OOMKilled'));
await p.click('#dTabs [data-dtab=fix]'); await p.click('#dAskAgent'); await p.waitForTimeout(400);
check('no spec change on a GitOps-managed app', await p.isDisabled('#dDiag [data-fix=patch_memory_limit]') && await p.isDisabled('#dL2Grid [data-fix=set_image]'));
await p.close();
p = await page('#/workloads', async () => {});
const row = (name) => `#workloadsBody [data-fix=rollout_restart][data-dep="${name}"]`;
check('Workloads tab: off for the GitOps app, on for the others', await p.isDisabled(row('api')) && await p.isEnabled(row('web')));
await p.close();

// A ticket for "web" opens web's pod, not web-admin's.
p = await page('#/overview', async (q) => {
  await q.route('**/l2/queue', (r) => r.fulfill(json({ items: [{ id: 'prod/web/X', namespace: 'prod', kind: 'Deployment', workload: 'web', pod: 'web-gone', failure_class: 'CrashLoopBackOff',
    severity: 'P1', status: 'open', owner: '', opened_at: Date.now() / 1000, updated_at: 1, summary: 's', notes: [], l2_actions: [], l1_tried: [] }] })));
  await q.route('**/cluster/workloads', async (r) => { const d = await (await r.fetch()).json(); d.items.push({ ...d.items.find((w) => w.name === 'web'), name: 'web-admin' }); await r.fulfill(json(d)); });
  await q.route('**/watch/containers', async (r) => { const d = await (await r.fetch()).json(); d.items = ['web-admin-5c6d7f8b9-abcde', 'web-7d9f8c6b5-x2k4q'].map((pod) => ({ ...d.items[0], namespace: 'prod', pod })); await r.fulfill(json(d)); });
});
await p.waitForTimeout(1000); await p.click('#mainTabs [data-tab=l2]'); await p.waitForTimeout(500);
check('a ticket opens its own app\'s pod', (await p.getAttribute('#l2List [data-dtab=fix]', 'data-open-pod')) === 'web-7d9f8c6b5-x2k4q');

await p.close();

// A Deployment and a StatefulSet may share a name: a fix is noted on the ticket of the one you opened.
const tk = (kind) => ({ id: `prod/${kind}/api/X`, namespace: 'prod', kind, workload: 'api', pod: 'gone', failure_class: 'CrashLoopBackOff',
  severity: 'P1', status: 'open', owner: '', opened_at: Date.now() / 1000, updated_at: 1, summary: 's', notes: [], l2_actions: [], l1_tried: [] });
p = await page(API, (q) => q.route('**/l2/queue', (r) => r.fulfill(json({ items: [tk('StatefulSet'), tk('Deployment')] }))));
await p.click('#dTabs [data-dtab=fix]'); await p.waitForTimeout(400);
check('a fix is noted on the right one of two same-named apps', (await p.getAttribute('#dL2Grid [data-fix=set_image]', 'data-ticket')) === 'prod/Deployment/api/X');
await p.close();

// The saved namespace survives a load where the workloads arrive before the containers.
p = await page('#/overview', async (q) => {
  await q.addInitScript(() => localStorage.setItem('podObserverNs', 'only-pods'));
  await q.route('**/watch/containers', async (r) => { const d = await (await r.fetch()).json(); d.namespaces.push('only-pods'); await later(r, 1000, d); });
});
check('the saved namespace filter isn\'t dropped while loading', (await p.inputValue('#nsFilter')) === 'only-pods');
await p.close();

// A slow preview never replaces the dialog you're reading, and never opens after you closed it.
p = await page('#/workloads', (q) => q.route('**/fix/*', (r) => r.request().method() === 'POST'
  ? later(r, 1200, { success: true, dry_run: true, message: 'ok', target: 'x', namespace: 'prod', action: 'x' }) : r.continue()));
const title = () => p.evaluate(() => document.getElementById('modal').hidden ? null : document.getElementById('modalTitle').textContent);
const button = (fix, dep) => `#workloadsBody [data-fix=${fix}][data-dep="${dep}"]`;
await p.click(button('rollout_restart', 'web')); await p.waitForTimeout(200);
check('the dialog opens at once, with nothing to confirm yet', (await title()) === 'Rollout restart' && !(await p.isVisible('#modalOk')));
check('no second fix can be started behind it', await p.evaluate(() => document.getElementById('app').inert));
await p.waitForTimeout(1500);
check('then it can be confirmed', await p.isVisible('#modalOk'));
await p.click('#modalCancel');
check('focus returns to the button', await p.evaluate(() => document.activeElement?.dataset?.fix === 'rollout_restart'));
await p.click(button('rollout_restart', 'web')); await p.waitForTimeout(200); await p.keyboard.press('Escape');
await p.click(button('rollback_deployment', 'db')); await p.waitForTimeout(1050);
check('a cancelled preview doesn\'t come back over the next one', (await title()) === 'Roll back');
await p.waitForTimeout(900);
check('the confirm button belongs to the last fix', (await title()) === 'Roll back' && await p.isVisible('#modalOk'));

check('no page errors', errs.length === 0);
console.log(failed ? `${failed} FAILED` : 'all passed');
await b.close();
process.exit(failed ? 1 : 0);
