import { chromium } from 'playwright';
const B = process.env.BASE_URL || 'http://localhost:8090';
const b = await chromium.launch({ executablePath: process.env.CHROME_PATH || undefined });
const p = await b.newPage({ viewport: { width: 1100, height: 800 } });
let failed = 0; const check = (n, c) => { if (!c) failed++; console.log(`${c ? 'PASS' : 'FAIL'} ${n}`); };
const errs = []; p.on('pageerror', (e) => errs.push(e.message));
await p.route('**/agent/propose', (r) => r.fulfill({ contentType: 'application/json', body: JSON.stringify({
  pod: 'batch-x', namespace: 'default', deployment: null, classification: 'OOMKilled', confidence: 'high',
  finding: 'Container exceeded its 128Mi memory limit.', root_cause: 'Heap grows past the limit under load.',
  evidence: { next_steps: ['Raise the memory limit', 'Profile the heap'] }, summary: '', tool_calls_made: 3 }) }));
await p.goto(`${B}/#/overview/pod/default/batch-x`); await p.waitForTimeout(2500);
await p.click('#dTabs [data-dtab=fix]'); await p.click('#dAskAgent'); await p.waitForTimeout(800);
const t = await p.textContent('#dDiag');
check('shows classification, finding, root cause, next steps', ['OOMKilled', 'confidence high', '128Mi', 'Heap grows', 'Profile the heap'].every((x) => t.includes(x)));
check('offers the matching fix button', await p.isVisible('#dDiag [data-fix=patch_memory_limit]'));
check('no undefined/object leaks', !/undefined|\[object Object\]/.test(t));
const r = await (await fetch(`${B}/openapi.json`)).json();
check('dead endpoints gone', !['/observe/pod', '/observe/events', '/l1/sweep'].some((x) => x in r.paths) && '/agent/propose' in r.paths);
check('no page errors', errs.length === 0);
console.log(failed ? `${failed} FAILED` : 'all passed');
await b.close();
process.exit(failed ? 1 : 0);
