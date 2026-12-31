import { chromium } from 'playwright';
import os from 'os';
const B = process.env.BASE_URL || 'http://localhost:8090';
const b = await chromium.launch({ executablePath: process.env.CHROME_PATH || undefined });
const p = await b.newPage({ viewport: { width: 1100, height: 800 } });
let failed = 0; const check = (n, c) => { if (!c) failed++; console.log(`${c ? 'PASS' : 'FAIL'} ${n}`); };
const errs = []; p.on('pageerror', (e) => errs.push(e.message));
// 1. bare pod (no owning workload) -> restart dry-run must work, not 422
await p.goto(`${B}/#/overview/pod/default/batch-x`); await p.waitForTimeout(2500);
check('Pending pod: summary leads with why it cannot be scheduled',
  (await p.textContent('#dSummary .verdict')).includes("Pending. Can't be scheduled: 0/3 nodes are available: 3 Insufficient cpu."));
await p.click('#dTabs [data-dtab=fix]'); await p.click('#dFixGrid [data-fix=restart_pod]'); await p.waitForTimeout(900);
const body = await p.textContent('#modalBody');
check('bare pod restart: real dry-run result, no [object Object]', !body.includes('[object Object]') && body.includes('Dry-run passed'));
check('bare pod: warned it will not come back, destructive styling',
  (await p.textContent('#modalTitle')) === 'Delete pod (no controller)' && body.includes('nothing will recreate it')
  && (await p.getAttribute('#modalOk', 'class')) === 'danger-solid');
await p.screenshot({ path: (process.argv[2] || os.tmpdir()) + '/fix-barepod.png' });
await p.keyboard.press('Escape');
// 2. a failing dry-run: the Apply button is really gone (not an empty blue box)
await p.route('**/fix/restart_pod', (r) => r.fulfill({ status: 422, contentType: 'application/json',
  body: JSON.stringify({ detail: [{ loc: ['body', 'kind'], msg: "Input should be 'deployment', 'statefulset' or 'daemonset'" }] }) }));
await p.click('#dFixGrid [data-fix=restart_pod]'); await p.waitForTimeout(900);
check('failed dry-run hides the Apply button', !(await p.isVisible('#modalOk')));
const msg = await p.textContent('#modalBody');
check('validation error is readable', msg.includes("kind: Input should be 'deployment'") && !msg.includes('[object Object]'));
await p.screenshot({ path: (process.argv[2] || os.tmpdir()) + '/fix-failed.png' });
check('no page errors', errs.length === 0);
console.log(failed ? `${failed} FAILED` : 'all passed');
await b.close();
process.exit(failed ? 1 : 0);
