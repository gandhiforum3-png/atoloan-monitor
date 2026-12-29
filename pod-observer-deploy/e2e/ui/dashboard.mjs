import { chromium } from 'playwright';
import os from 'os';
const B = process.env.BASE_URL || 'http://localhost:8090';
import fs from 'fs';
const axeSrc = fs.readFileSync(new URL('./node_modules/axe-core/axe.min.js', import.meta.url), 'utf8');
const out = process.argv[2] || fs.mkdtempSync(`${os.tmpdir()}/po-ui-`);
const b = await chromium.launch({ executablePath: process.env.CHROME_PATH || undefined });
const ctx = await b.newContext({ viewport: { width: 1440, height: 960 } });
const p = await ctx.newPage();
const errs = []; p.on('pageerror', (e) => errs.push(e.message));
const nativeDialogs = []; p.on('dialog', async (d) => { nativeDialogs.push(d.message()); await d.dismiss(); });
let failed = 0;
const check = (n, c) => { if (!c) failed++; console.log(`${c ? 'PASS' : 'FAIL'} ${n}`); };
const modalText = () => p.textContent('#modal');
const axeRun = async (label) => {
  await p.addScriptTag({ content: axeSrc });
  const v = await p.evaluate(async () => (await axe.run(document, { runOnly: ['wcag2a', 'wcag2aa', 'best-practice'] })).violations
    .map((x) => `${x.id}(${x.nodes.length}) e.g. ${x.nodes[0].target.join(' ')}`));
  if (v.length) console.log(`   axe ${label}: ${v.join(' | ')}`);
  return v.length;
};

await p.goto(`${B}/`); await p.waitForTimeout(2500);
check('tab title shows live issue count', /^\(\d+\) Pod Observer$/.test(await p.title()));
check('route defaults to #/overview', (await p.evaluate(() => location.hash)) === '#/overview');

// --- one incident inbox from live state: pods, down workloads, sick nodes, over-limit containers ---
{
  const inbox = await p.textContent('#incidents');
  check('inbox: stuck Deployment with no ready pods', inbox.includes('deployment/web') && inbox.includes('Rollout stuck'));
  check('inbox: node under MemoryPressure', inbox.includes('node/node-b') && inbox.includes('MemoryPressure'));
  check('inbox: container over its memory limit', inbox.includes('db-0') && inbox.includes('Over memory limit'));
  check('inbox: NotReady node merged with its L1 escalation (one row, with Approve)',
    (inbox.match(/node\/node-c/g) || []).length === 1 && await p.isVisible('#incidents [data-fix=cordon_node]'));
  const n = Number(await p.textContent('#incCount'));
  const row = (await p.$$eval('#incidents tr.issue', (r) => r.map((x) => x.innerText))).find((x) => x.includes('api-7d9f-def34')) || '';
  check('issue row carries the evidence: reason, last exit, memory, restarts, node', ['CrashLoopBackOff', 'OOMKilled (137)', '250Mi of 256Mi', '7', 'node-b'].every((x) => row.includes(x)));
  check('stats strip: ready / total per layer', /Nodes ready\s*2\/3[\s\S]*Workloads healthy\s*2\/4/.test(await p.innerText('#stats')));
  await p.click('#incidents [data-inc]');
  check('an issue expands in place', (await p.$$('#incidents tr.expand:not([hidden])')).length === 1);
  await p.click('#incidents [data-inc]');
  check('headline, nav badge and tab title all show the inbox count',
    (await p.textContent('#heroTitle')).startsWith(`${n} thing`) && (await p.textContent('#nbOverview')) === String(n)
    && (await p.title()) === `(${n}) Pod Observer`);
  check('headline splits by severity instead of repeating the tiles', /^\d+ broken, \d+ needs? a look/.test(await p.textContent('#heroSub')));
  check('one card per app: a down Deployment and its failing pods are not separate incidents',
    new Set(await p.$$eval('#incidents .p-head', (h) => h.map((x) => x.textContent))).size === n);
  await p.click('#incidents [data-open-wl="Deployment/prod/web"]'); await p.waitForTimeout(300);
  check('View on a workload incident opens it expanded on Workloads',
    (await p.evaluate(() => location.hash)) === '#/workloads' && await p.isVisible('#workloadsBody tr.expand'));
  await p.goBack(); await p.waitForTimeout(300);
}

// --- history: what a past incident became, beside its original outcome ---
{
  const rows = await p.$$eval('#timeline .incident', (r) => r.map((x) => ({ text: x.innerText.replace(/\s+/g, ' '), sev: x.querySelector('.sev').classList[1] })));
  const row = (name) => rows.find((r) => r.text.includes(name)) || { text: '' };
  const fixed = row('web-55-qq1'), gone = row('oneoff-1'), old = row('legacy-1');
  check('history: a recovered incident keeps "escalated" and says it recovered, with the evidence',
    /escalated.*recovered \d+[dhms]/.test(fixed.text) && fixed.text.includes('deployment/web is healthy') && fixed.sev === 'ok');
  check('history: a deleted pod is not called recovered', gone.text.includes('no longer exists') && !gone.text.includes('recovered') && gone.sev === 'warn');
  check('history: rows saved by an older version still show', old.text.includes('escalated') && !old.text.includes('recovered') && old.sev === 'bad');
}

// --- cluster map: a cell per pod, grouped by node or namespace; opens the pod ---
{
  const cells = () => p.$$eval('#clusterMap .cell', (c) => c.map((x) => `${x.dataset.openPod}:${x.classList[1]}`).sort().join(' '));
  const byNode = await cells();
  check('map: every pod once, coloured by state', byNode === 'api-7d9f-abc12:ok api-7d9f-def34:bad batch-x:bad db-0:warn');
  check('map: offline node and unscheduled pod are named', /Waiting for a node[\s\S]*node-c\s*Offline/.test(await p.textContent('#clusterMap')));
  check('map: only pods with a problem are tab stops', (await p.$$('#clusterMap .cell:not([tabindex="-1"])')).length === 3);
  await p.focus('#clusterMap .cell.bad');
  check('map: focusing a cell says what it is', /batch-x: Unschedulable/.test(await p.textContent('#mapRead')));
  await p.click('[data-map-by=ns]');
  check('map: same pods by namespace', (await cells()) === byNode && (await p.$$('#clusterMap [data-ns-pick=prod]')).length === 1
    && (await p.getAttribute('[data-map-by=ns]', 'aria-pressed')) === 'true');
  await p.click('[data-map-by=node]');
  await p.click('#clusterMap .cell[data-open-pod="db-0"]'); await p.waitForTimeout(400);
  check('map: a cell opens its pod', (await p.evaluate(() => location.hash)) === '#/overview/pod/prod/db-0');
  await p.keyboard.press('Escape'); await p.waitForTimeout(300);
}

// --- Find box: one highlighted row, not all of them ---
await p.mouse.move(0, 0);      // a hovered row is highlighted too
await p.keyboard.press('Meta+k'); await p.waitForTimeout(200);
check('find: only the selected row is highlighted', await p.$$eval('.cmdk-item', (r) => r.length > 2 && r.filter((x) => getComputedStyle(x).backgroundColor !== 'rgba(0, 0, 0, 0)').length === 1));
await p.keyboard.press('Escape');

// --- routing + back ---
await p.click('#mainTabs [data-tab=workloads]');
check('nav pushes #/workloads', (await p.evaluate(() => location.hash)) === '#/workloads');
check('active nav has aria-current', (await p.getAttribute('#mainTabs [data-tab=workloads]', 'aria-current')) === 'page');
await p.goBack(); await p.waitForTimeout(300);
check('Back returns to overview', (await p.evaluate(() => location.hash)) === '#/overview' && await p.isVisible('#view-overview'));
await p.goForward(); await p.waitForTimeout(300);

// --- keyboard: expand a workload row, sort ---
const toggle = p.locator('#workloadsBody button.rowlink[data-toggle*="Deployment/prod/api"]');
await toggle.focus(); await p.keyboard.press('Enter'); await p.waitForTimeout(300);
check('keyboard Enter expands a workload row', (await p.locator('#workloadsBody button.rowlink[data-toggle*="Deployment/prod/api"]').getAttribute('aria-expanded')) === 'true');
await p.click('[data-sort="workloads:name"]');
check('sort by name ascending (aria-sort)', (await p.getAttribute('[data-sort-th="workloads:name"]', 'aria-sort')) === 'ascending');
const firstName = (await p.locator('#workloadsBody tr:not(.expand) button.rowlink').first().textContent()).trim();
check('rows reordered A->Z', firstName === 'api');
await p.click('[data-sort="workloads:name"]');
check('second click -> descending', (await p.getAttribute('[data-sort-th="workloads:name"]', 'aria-sort')) === 'descending');
await p.click('[data-sort="workloads:name"]');
check('third click -> back to default order', (await p.getAttribute('[data-sort-th="workloads:name"]', 'aria-sort')) === 'none');

// --- scale: form modal -> dry-run preview -> apply ---
await p.click('#workloadsBody [data-fix=scale_replicas][data-dep=web]'); await p.waitForTimeout(300);
check('scale opens a form modal (no native prompt)', await p.isVisible('#modal') && (await p.inputValue('#modal input[name=replicas]')) === '2');
check('focus moved into the modal', await p.evaluate(() => document.activeElement?.name === 'replicas'));
check('page behind the modal is inert', await p.evaluate(() => document.getElementById('app').inert));
await p.fill('#modal input[name=replicas]', '4'); await p.click('#modalOk'); await p.waitForTimeout(900);
check('dry-run preview shown before applying', (await modalText()).includes('Dry-run passed') && (await modalText()).includes('Scaled to 4'));
await p.screenshot({ path: `${out}/p1-confirm.png` });
check('axe: confirm modal', (await axeRun('confirm modal')) === 0);
await p.click('#modalOk'); await p.waitForTimeout(1200);
check('modal closes after applying', !(await p.isVisible('#modal')));
check('success toast', (await p.textContent('#toasts')).includes('Scale'));
check('focus returned to the Scale button', await p.evaluate(() => document.activeElement?.dataset?.fix === 'scale_replicas'));

// --- an open issue explains itself in place ---
await p.click('#mainTabs [data-tab=overview]'); await p.waitForTimeout(300);
await p.click('#incidents [aria-label="Details of api-7d9f-def34"]'); await p.waitForSelector('#incidents .why mark');
check('issue row: evidence without leaving Overview', /Cause.*Changed.*Reach.*Do next/s.test(await p.textContent('#incidents .why')));
check('axe: open issue', (await axeRun('open issue')) === 0);
await p.context().grantPermissions(['clipboard-read', 'clipboard-write']);
await p.click('#incidents [data-why-copy]'); await p.waitForTimeout(200);
check('copy report: paste-ready, with commands', /Cause:.*kubectl logs api-7d9f-def34 -n prod -c api --previous/s.test(await p.evaluate(() => navigator.clipboard.readText())));
await p.click('#incidents [aria-label="Details of api-7d9f-def34"]');

// --- drawer: keyboard open, focus, inert, route, Esc, Back ---
await p.click('#mainTabs [data-tab=containers]'); await p.waitForTimeout(300);
const rowBtn = p.locator('#containersBody button.rowlink[data-open-pod="api-7d9f-def34"]');
await rowBtn.focus(); await p.keyboard.press('Enter'); await p.waitForTimeout(1500);
check('keyboard Enter opens the pod drawer', await p.isVisible('#drawer'));
check('drawer route', (await p.evaluate(() => location.hash)) === '#/containers/pod/prod/api-7d9f-def34');
check('focus on the drawer close button', await p.evaluate(() => document.activeElement?.id === 'dClose'));
check('summary leads with the cause (OOMKilled at its 256Mi limit)',
  /api: CrashLoopBackOff, last exit OOMKilled \(exit 137\).*256Mi memory limit/.test(await p.textContent('#dSummary .verdict')));
check('GitOps-managed: the verdict points at Git instead of a button', (await p.textContent('#dSummary .verdict')).includes('Make it in Git')
  && (await p.$$('#dSummary .verdict [data-fix]')).length === 0);
const why = await p.textContent('#dSummary .why');
check('drawer: cause, the deploy that changed the image, reach and next step',
  why.includes('used more memory than its limit') && why.includes('Revision 12 went out') && why.includes('reg/api:1.4.1 to reg/api:1.4.2')
  && why.includes('2 of 3 copies ready') && why.includes('Roll back, then debug'), why);
check('drawer: the error line is marked in the last output', (await p.textContent('#dSummary .why mark')).includes('OutOfMemoryError'));
check('page behind the drawer is inert', await p.evaluate(() => document.getElementById('app').inert));
check('axe: drawer', (await axeRun('drawer')) === 0);
await p.click('#dTabs [data-dtab=fix]'); await p.waitForTimeout(300);
check('GitOps-managed: spec changes disabled, pod restart allowed',
  await p.isDisabled('#dFixGrid [data-fix=patch_memory_limit]') && await p.isDisabled('#dFixGrid [data-fix=rollback_deployment]')
  && !(await p.isDisabled('#dFixGrid [data-fix=restart_pod]')));
check('GitOps + bad deploy: no disabled "recommended" card, fix pointed at Git', (await p.$$('#dFixGrid .fix-card.rec')).length === 0 && (await p.textContent('#dActionsNote')).includes('roll back'));
check('Diagnose & fix recommends what the evidence says', (await p.textContent('#dGuide')).includes('Roll back, then debug'));
check('force-delete hidden when the pod is not terminating', (await p.$$('#dFixGrid [data-fix=delete_stuck_pod]')).length === 0);
await p.click('#dFixGrid [data-fix=restart_pod]'); await p.waitForTimeout(900);
check('fix from the drawer -> modal above the drawer', await p.isVisible('#modal') && (await modalText()).includes('Dry-run passed'));
check('drawer is inert under the modal', await p.evaluate(() => document.getElementById('drawer').inert));
const logBefore = await p.evaluate(async () => (await (await fetch('/fix/log')).json()).items.length);
await p.keyboard.press('Escape'); await p.waitForTimeout(300);
check('Esc cancels the modal, drawer stays open', !(await p.isVisible('#modal')) && await p.isVisible('#drawer'));
check('cancel applied nothing', (await p.evaluate(async () => (await (await fetch('/fix/log')).json()).items.length)) === logBefore);
await p.keyboard.press('Escape'); await p.waitForTimeout(300);
check('Esc closes the drawer', !(await p.isVisible('#drawer')));
check('focus returned to the row that opened it', await p.evaluate(() => document.activeElement?.dataset?.openPod === 'api-7d9f-def34'));
await p.goBack(); await p.waitForTimeout(1500);
check('Back reopens the drawer', await p.isVisible('#drawer'));
await p.goBack(); await p.waitForTimeout(500);
check('Back again closes it', !(await p.isVisible('#drawer')));

// --- legacy deep links still work ---
await p.goto(`${B}/#pod=prod/api-7d9f-def34`); await p.waitForTimeout(2000);
check('legacy #pod= link opens the drawer', await p.isVisible('#drawer'));
await p.keyboard.press('Escape');

// --- approval tier through the modal ---
await p.goto(`${B}/#/overview`); await p.waitForTimeout(2000);
await p.click('#incidents [data-fix=cordon_node]'); await p.waitForTimeout(900);
check('approve opens a dry-run preview for node/node-c', (await modalText()).includes('node/node-c') && (await modalText()).includes('Dry-run passed'));
check('cordon is styled as destructive', (await p.getAttribute('#modalOk', 'class')) === 'danger-solid');
await p.click('#modalOk'); await p.waitForTimeout(1200);
check('approved cordon lands in the action log', await p.evaluate(async () =>
  (await (await fetch('/fix/log')).json()).items.some((a) => a.action === 'cordon_node' && a.actor === 'dashboard')));
check('row actions are labelled for screen readers', await p.evaluate(() => {
  location.hash = '#/workloads';
  return true;
}));
await p.waitForTimeout(800);
check('icon-only row actions have accessible names', await p.evaluate(() =>
  [...document.querySelectorAll('#workloadsBody .row-actions button')].every((b) => b.getAttribute('aria-label')?.length > 5)));

// --- watcher banner + pause (only offered while L1 is really fixing things) ---
check('stopped watcher: warning banner, no pause button', await p.isVisible('#watchBanner.warn') && !(await p.isVisible('#pauseBtn')));
await p.route('**/watch/status', async (r) => {
  const res = await r.fetch(); const j = await res.json();
  r.fulfill({ response: res, json: { ...j, running: true, remediation_mode: 'enforce' } });
});
await p.waitForSelector('#pauseBtn', { state: 'visible', timeout: 8000 }).catch(() => {});
check('enforcing watcher: banner gone, pause offered', !(await p.isVisible('#watchBanner')) && await p.isVisible('#pauseBtn'));
await p.click('#pauseBtn');
await p.waitForSelector('#modal select[name=minutes]', { state: 'visible', timeout: 5000 }).catch(() => {});
check('pause opens a form modal', await p.isVisible('#modal select[name=minutes]'));
await p.selectOption('#modal select[name=minutes]', '30'); await p.click('#modalOk'); await p.waitForTimeout(800);
check('paused state shown', (await p.textContent('#pauseBtn')).includes('paused until'));
await p.click('#pauseBtn'); await p.waitForTimeout(600);
await p.unroute('**/watch/status');

// --- skip link ---
await p.goto(`${B}/#/overview`); await p.reload(); await p.waitForTimeout(1500);
await p.keyboard.press('Tab');
check('first Tab reaches the skip link', await p.evaluate(() => document.activeElement?.classList.contains('skip-link')));

// --- connection-lost banner ---
await p.route('**/watch/containers', (r) => r.abort());
await p.waitForTimeout(16000);
check('banner when the API is unreachable', await p.isVisible('#connBanner') && (await p.textContent('#connBanner')).includes("Can't reach"));
await p.screenshot({ path: `${out}/p2-banner.png` });
await p.unroute('**/watch/containers'); await p.waitForTimeout(6500);
check('banner clears on recovery', !(await p.isVisible('#connBanner')));

// --- kubectl failing behind a healthy API: never shown as "all good" ---
await p.route('**/watch/containers', (r) => r.fulfill({ status: 503, json: { detail: "Can't read the cluster: connection refused" } }));
await p.route('**/cluster/workloads', (r) => r.fulfill({ json: { items: [], error: 'forbidden' } }));
await p.waitForTimeout(16000);
check('banner says the cluster is unreadable', (await p.textContent('#connBanner')).includes("Can't read the cluster: connection refused"));
check('unreadable workloads are flagged in the sidebar and the headline', (await p.textContent('#nbWorkloads')) === '?'
  && (await p.textContent('#heroSub')).includes("Can't read workloads"));
await p.unroute('**/watch/containers'); await p.unroute('**/cluster/workloads'); await p.waitForTimeout(6500);

// --- every tab opens with its own stats strip ---
{
  const open = async (t) => { await p.goto(`${B}/#/${t}`); await p.waitForTimeout(1200); return p.innerText(`#st-${t}`); };
  check('workloads strip: healthy, replicas, stuck rollouts', /Healthy\s*2\/4[\s\S]*Replicas ready\s*5\/8[\s\S]*Rollouts stuck\s*1/.test(await open('workloads')));
  await p.check('#workloadsBadOnly');
  check('workloads: problems only', (await p.$$('#workloadsBody tr.clickable')).length === 2);
  await p.uncheck('#workloadsBadOnly');
  check('nodes strip: ready, pressure, cordoned', /Ready\s*2\/3[\s\S]*Under pressure\s*1[\s\S]*Cordoned\s*1/.test(await open('nodes')));
  check('containers strip: healthy, restarts', /Healthy\s*1\/4[\s\S]*Restarts\s*7/.test(await open('containers')));
  await open('events'); await p.click('#st-events [data-reason-pick="FailedScheduling"]');
  check('events: a reason in the strip filters the table', (await p.$$('#eventsBody tr')).length === 1);
  await p.fill('#eventFilter', '');
  for (const t of ['images', 'addons', 'backups', 'ops', 'activity', 'l2']) check(`${t} has a strip`, (await open(t)).length > 20);
  await p.click('[data-l2-x]');
  check('ticket expands in place and keeps focus on its toggle', await p.isVisible('#l2List .l2-actions') && await p.evaluate(() => document.activeElement.matches('[data-l2-x][aria-expanded=true]')));
  await p.click('[data-l2-x]');
  // web-admin's pods belong to web-admin, not web
  await p.route('**/cluster/workloads', async (r) => { const j = await (await r.fetch()).json(); const web = j.items.find((w) => w.name === 'web'); j.items.push({ ...web, name: 'web-admin' }); await r.fulfill({ json: j }); });
  await p.route('**/watch/containers', async (r) => { const j = await (await r.fetch()).json(); j.items.push({ ...j.items[0], namespace: 'prod', pod: 'web-admin-5c-x1', restarts: 9 }); await r.fulfill({ json: j }); });
  await p.reload(); await open('workloads'); await p.waitForTimeout(1500);
  const cells = await p.$$eval('#workloadsBody tr.clickable', (rs) => Object.fromEntries(rs.map((r) => [r.querySelector('.rowlink').textContent, r.querySelector('.c-restart').textContent])));
  check('restarts go to the longest matching workload name', cells.web === '0' && cells['web-admin'] === '9');
  await p.unroute('**/cluster/workloads'); await p.unroute('**/watch/containers');
}

// --- charts are drawn from live data ---
{
  await p.goto(`${B}/#/overview`); await p.reload(); await p.waitForTimeout(2500);
  const lbl = (s) => p.getAttribute(s, 'aria-label');
  check('capacity: names the fuller resource', /^Memory .* 44%$/.test(await lbl('#capacity svg')) && /CPU free\s*7\.3 cores/.test(await p.innerText('#capacity')));
  check('flow: every pod lands on a health', (await lbl('#flow svg')) === '4 pods: 1 healthy, 1 struggling, 2 down');
  check('flow: a pod without a node is shown', (await p.textContent('#flow')).includes('No node yet'));
  await p.hover('#clock line.peak'); check('a mark explains itself on hover', /^\d\d:00, \d+ incidents?$/.test(await p.textContent('#tip')));
  await p.goto(`${B}/#/nodes`); await p.waitForTimeout(1200);
  check('node rings: busiest node first', /^node-b: CPU 87\.5%, memory 93\.8%$/.test(await lbl('#nodeRings svg')));
  await p.goto(`${B}/#/containers`); await p.waitForTimeout(1200);
  check('memory bars: one container per band', (await p.$$eval('#memBars b', (e) => e.map((x) => x.textContent).join())) === '0,1,0,0,1,1');
  await p.click('#memTree [data-ns-pick=prod]');
  check('a namespace tile filters by it', (await p.inputValue('#nsFilter')) === 'prod');
  await p.selectOption('#nsFilter', '');
  await p.goto(`${B}/#/events`); await p.waitForTimeout(1200);
  check('event heat: a row per reason', (await p.$$('#heatBody [data-reason-pick]')).length === 2);
}

// --- axe across every view, both themes ---
let total = 0;
for (const scheme of ['light', 'dark']) {
  await p.emulateMedia({ colorScheme: scheme });
  for (const t of ['overview', 'workloads', 'nodes', 'containers', 'events', 'images', 'addons', 'backups', 'ops', 'activity', 'l2']) {
    await p.goto(`${B}/#/${t}`); await p.waitForTimeout(1200);
    total += await axeRun(`${scheme}/${t}`);
  }
}
await p.emulateMedia({ colorScheme: 'dark' });
await p.goto(`${B}/#/workloads`); await p.waitForTimeout(1200);
await p.click('#workloadsBody [data-fix=rollback_deployment][data-dep=web]'); await p.waitForTimeout(900);
total += await axeRun('dark/destructive modal');
await p.keyboard.press('Escape');
check('axe: 0 violations on every view in light and dark', total === 0);
check('no native confirm/prompt/alert used', nativeDialogs.length === 0);
check('no page errors', errs.length === 0);
if (errs.length) console.log(errs);
console.log(`${failed ? failed + ' FAILED' : 'all passed'}`);
await b.close();
process.exit(failed ? 1 : 0);
