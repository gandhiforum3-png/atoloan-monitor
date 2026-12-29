// The dashboard on a phone: no sideways scrolling, and axe-core including the WCAG 2.1 / 2.2 rules.
import { chromium } from 'playwright';
import fs from 'fs';
const B = process.env.BASE_URL || 'http://localhost:8090';
const axeSrc = fs.readFileSync(new URL('./node_modules/axe-core/axe.min.js', import.meta.url), 'utf8');
const b = await chromium.launch({ executablePath: process.env.CHROME_PATH || undefined });
const p = await (await b.newContext({ viewport: { width: 320, height: 640 } })).newPage();     // 320 px is also 1280 px at 400 % zoom
let failed = 0; const check = (n, c) => { if (!c) failed++; console.log(`${c ? 'PASS' : 'FAIL'} ${n}`); };
const errs = []; p.on('pageerror', (e) => errs.push(e.message));

for (const t of ['overview', 'workloads', 'nodes', 'containers', 'events', 'images', 'addons', 'backups', 'ops', 'activity', 'l2']) {
  await p.goto(`${B}/#/${t}`); await p.waitForTimeout(1200);
  check(`${t}: the page doesn't scroll sideways`, await p.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  await p.addScriptTag({ content: axeSrc });
  const v = await p.evaluate(async () => (await axe.run(document, {
    runOnly: ['wcag2a', 'wcag2aa', 'wcag21a', 'wcag21aa', 'wcag22aa', 'best-practice'], rules: { 'target-size': { enabled: true } },
  })).violations.map((x) => `${x.id}(${x.nodes.length}) e.g. ${x.nodes[0].target.join(' ')}`));
  check(`${t}: axe ${v.join(' | ') || 'clean'}`, v.length === 0);
}

// A wide table can be scrolled with the keyboard, and says what it is.
await p.goto(`${B}/#/addons`); await p.waitForTimeout(1200);
const table = p.locator('#sec-Ingresses .ctable-wrap');
check('a wide table is a named region', await table.getAttribute('role') === 'region' && /Ingresses/.test(await table.getAttribute('aria-label') || ''));
await table.focus(); await p.keyboard.press('ArrowRight'); await p.waitForTimeout(300);
check('arrow keys scroll it', await table.evaluate((e) => e.scrollLeft > 0));

// Every badge in the navigation says what it counts.
const mute = await p.$$eval('.nav-item:not([hidden])', (els) => els.filter((e) => e.querySelector('.nav-badge')?.textContent && !e.getAttribute('aria-label')).map((e) => e.textContent.trim()));
check(`navigation badges are announced with a meaning (${mute.join(', ') || 'all'})`, mute.length === 0);

// Room to spare: the table stops being a tab stop.
await p.setViewportSize({ width: 1440, height: 900 }); await p.waitForTimeout(500);
check('a table that fits is not a tab stop', await table.getAttribute('tabindex') === null);
check('no page errors', errs.length === 0);
console.log(failed ? `${failed} FAILED` : 'all passed');
await b.close();
process.exit(failed ? 1 : 0);
