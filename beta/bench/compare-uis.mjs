#!/usr/bin/env node
// Head-to-head: classic vs beta, same machine, same network, same production
// backend. The click-latency bench only ever measured beta against itself, so
// "beta feels slower than classic" was never actually tested.
//
//   node bench/compare-uis.mjs [--reps=5] [--origin=https://...]
import { chromium } from 'playwright'
import { PROBE_SOURCE } from './probe.mjs'

const argv = Object.fromEntries(process.argv.slice(2).map(a => {
  const m = a.match(/^--([^=]+)(?:=(.*))?$/); return m ? [m[1], m[2] ?? 'true'] : [a, 'true']
}))
const ORIGIN = argv.origin ?? 'https://ship-of-fools.onrender.com'
const REPS = Number(argv.reps ?? 5)
const QUIET = 150, MAXW = 20000

const median = a => { if(!a.length) return null; const s=[...a].sort((x,y)=>x-y); const m=s.length>>1
  return s.length%2 ? s[m] : (s[m-1]+s[m])/2 }
const r1 = n => n==null?null:Math.round(n*10)/10

// Each UI describes how to reach the same two interactions.
const UIS = {
  classic: {
    path: '/',
    // .year-item, not #years-list: the container ships in the static HTML and
    // is filled with `.skeleton` rows, so waiting on it measured HTML parse
    // while beta's equivalent waited on /api/years. Both now wait for real data.
    ready: '#years-list > .year-item',
    years: '#years-list > *',
    // .show-item only — classic paints 12 `.skeleton` rows instantly, and
    // counting those measured the skeleton, not the data (6ms for a round trip).
    shows: '#shows-list > .show-item',
    tracks: '#tracks-container',
    yearLabel: y => ({ sel: '#years-list > *', text: String(y) }),
    trackCount: () => document.querySelectorAll('#tracks-container .track-row, #tracks-container li, #tracks-container [data-track]').length,
  },
  beta: {
    path: '/beta',
    ready: 'nav[aria-label="Years"] button',
    years: 'nav[aria-label="Years"] button',
    shows: 'section[aria-label^="Shows in"] ul li button',
    tracks: 'section[aria-labelledby^="set-"]',
    yearLabel: y => ({ sel: 'nav[aria-label="Years"] button', text: String(y) }),
    trackCount: () => document.querySelectorAll('section[aria-labelledby^="set-"] ul li button').length,
  },
}

async function settle(page, until) {
  const deadline = Date.now() + MAXW
  for (;;) {
    const q = await page.evaluate(() => ({ quietFor: window.__bench.quietFor(), touched: window.__bench.batches > 0 }))
    if (q.touched && q.quietFor >= QUIET && (!until || await until())) break
    if (Date.now() > deadline) { const m = await page.evaluate(()=>window.__bench.finish()); return {...m, timedOut:true} }
    await page.waitForTimeout(25)
  }
  return page.evaluate(() => window.__bench.finish())
}

async function runUI(browser, name) {
  const ui = UIS[name]
  const ctx = await browser.newContext({ viewport: { width: 1600, height: 950 } })
  await ctx.addInitScript({ content: PROBE_SOURCE })
  const page = await ctx.newPage()
  const errs = []
  page.on('pageerror', e => errs.push(String(e).slice(0, 160)))

  // ── cold page load: navigation start -> interactive list ──
  const t0 = Date.now()
  await page.goto(ORIGIN + ui.path, { waitUntil: 'commit', timeout: 60000 })
  await page.waitForSelector(ui.ready, { timeout: 60000 })
  const loadMs = Date.now() - t0
  const bytes = await page.evaluate(() => performance.getEntriesByType('resource')
    .reduce((s, r) => s + (r.transferSize || 0), 0))
  await page.waitForTimeout(1500)

  const yearMs = [], showMs = [], yearPaint = [], showPaint = []
  for (let i = 0; i < REPS; i++) {
    // year switch (cold-ish: walk a different year each rep)
    const y = [1969, 1972, 1974, 1981, 1985, 1989, 1993][i % 7]
    const { sel, text } = ui.yearLabel(y)
    const yb = page.locator(sel, { hasText: text }).first()
    if (await yb.count()) {
      await page.evaluate(() => window.__bench.begin())
      await yb.click({ noWaitAfter: true })
      const m = await settle(page, async () => (await page.locator(ui.shows).count()) > 0)
      if (!m.timedOut && m.settleMs != null) { yearMs.push(m.settleMs); yearPaint.push(m.firstPaintMs ?? 0) }
      await page.waitForTimeout(300)
    }
    // show open
    const n = await page.locator(ui.shows).count()
    if (n > 1) {
      const row = page.locator(ui.shows).nth(1 + (i % Math.max(1, n - 1)))
      await page.evaluate(() => window.__bench.begin())
      await row.click({ noWaitAfter: true })
      const m = await settle(page, async () => await page.evaluate(ui.trackCount) > 0)
      if (!m.timedOut && m.settleMs != null) { showMs.push(m.settleMs); showPaint.push(m.firstPaintMs ?? 0) }
      await page.waitForTimeout(300)
    }
  }
  await ctx.close()
  return { name, loadMs, kb: Math.round(bytes / 1024),
           yearSwitch: r1(median(yearMs)), showOpen: r1(median(showMs)),
           yearPaint: r1(median(yearPaint)), showPaint: r1(median(showPaint)),
           samples: { year: yearMs.length, show: showMs.length }, errors: errs.length }
}

const browser = await chromium.launch({ channel: 'chrome', headless: true })
const rows = []
for (const name of ['classic', 'beta']) rows.push(await runUI(browser, name))
await browser.close()

console.log('\nUI        load(ms)  transfer(KB)  yearSwitch(ms)  showOpen(ms)  errs')
console.log('-'.repeat(72))
for (const r of rows) {
  console.log(`${r.name.padEnd(9)} ${String(r.loadMs).padStart(8)} ${String(r.kb).padStart(5)} ` +
    `${String(r.yearPaint).padStart(10)} ${String(r.yearSwitch).padStart(9)} ` +
    `${String(r.showPaint).padStart(10)} ${String(r.showOpen).padStart(9)} ${String(r.errors).padStart(5)}`)
}
const [c, b2] = rows
const d = (x, y) => y && x ? `${(((y - x) / x) * 100).toFixed(0)}%` : '—'
console.log('-'.repeat(72))
console.log(`beta vs classic:  load ${d(c.loadMs,b2.loadMs)}   yearPaint ${d(c.yearPaint,b2.yearPaint)}   yearData ${d(c.yearSwitch,b2.yearSwitch)}   showData ${d(c.showOpen,b2.showOpen)}`)
console.log('(positive = beta slower)')
