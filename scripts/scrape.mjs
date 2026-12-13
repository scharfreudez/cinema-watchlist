// Cinema Watchlist — Tahap 1 (simulasi): scrape XXI, CGV, Cinépolis + IMDb datasets + YouTube views.
// Node 20+, tanpa browser. Output: data/data.json, data/report.json, ringkasan di GITHUB_STEP_SUMMARY.
import * as cheerio from 'cheerio';
import { createGunzip } from 'node:zlib';
import { Readable } from 'node:stream';
import readline from 'node:readline';
import fs from 'node:fs/promises';
import crypto from 'node:crypto';

const UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36';
const BASE_HEADERS = {
  'User-Agent': UA,
  'Accept-Language': 'id-ID,id;q=0.9,en;q=0.8',
  'Accept': 'text/html,application/xhtml+xml,application/json;q=0.9,*/*;q=0.8',
};
const T0 = Date.now();
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ---------- waktu WIB ----------
const P = Object.fromEntries(new Intl.DateTimeFormat('en-GB', {
  timeZone: 'Asia/Jakarta', year: 'numeric', month: '2-digit', day: '2-digit',
  hour: '2-digit', minute: '2-digit', hour12: false,
}).formatToParts(new Date()).map((x) => [x.type, x.value]));
const TODAY_DMY = `${P.day}/${P.month}/${P.year}`;
const GENERATED = `${P.year}-${P.month}-${P.day} ${P.hour}:${P.minute} WIB`;
const YEAR = Number(P.year);

// ---------- HTTP ----------
class Jar {
  constructor() { this.c = new Map(); }
  header() { return [...this.c].map(([k, v]) => `${k}=${v}`).join('; '); }
  store(res) {
    const list = typeof res.headers.getSetCookie === 'function' ? res.headers.getSetCookie() : [];
    for (const s of list) {
      const nv = s.split(';')[0];
      const i = nv.indexOf('=');
      if (i > 0) this.c.set(nv.slice(0, i).trim(), nv.slice(i + 1).trim());
    }
  }
}

async function http(url, { method = 'GET', headers = {}, body, jar, timeout = 30000, retries = 2 } = {}) {
  let last;
  for (let a = 0; a <= retries; a++) {
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), timeout);
    const t1 = Date.now();
    try {
      let u = url, m = method, b = body, res;
      for (let hop = 0; hop < 6; hop++) {
        const h = { ...BASE_HEADERS, ...headers };
        if (jar && jar.c.size) h.Cookie = jar.header();
        res = await fetch(u, { method: m, headers: h, body: b, redirect: jar ? 'manual' : 'follow', signal: ctrl.signal });
        if (jar) jar.store(res);
        const loc = res.headers.get('location');
        if (jar && res.status >= 300 && res.status < 400 && loc) {
          u = new URL(loc, u).href;
          if (res.status !== 307 && res.status !== 308) { m = 'GET'; b = undefined; }
          await res.arrayBuffer().catch(() => {});
          continue;
        }
        break;
      }
      const text = await res.text();
      clearTimeout(timer);
      last = { ok: res.ok, status: res.status, text, url: u, ms: Date.now() - t1, server: res.headers.get('server'), cfray: res.headers.get('cf-ray'), mitigated: res.headers.get('cf-mitigated') };
      if ((res.status >= 500 || res.status === 429) && a < retries) { await sleep(2500 * (a + 1)); continue; }
      return last;
    } catch (e) {
      clearTimeout(timer);
      last = { ok: false, status: e.name === 'AbortError' ? 'timeout' : 'error', error: String(e.cause?.code || e.message), text: '', ms: Date.now() - t1 };
      if (a < retries) await sleep(2500 * (a + 1));
    }
  }
  return last;
}

async function pool(items, n, fn) {
  const out = new Array(items.length);
  let i = 0;
  await Promise.all(Array.from({ length: Math.min(n, items.length) }, async () => {
    while (i < items.length) { const k = i++; out[k] = await fn(items[k], k); }
  }));
  return out;
}

// ---------- helpers ----------
const hist = (arr) => arr.reduce((h, x) => ((h[x] = (h[x] || 0) + 1), h), {});
const snippet = (s) => (s || '').replace(/\s+/g, ' ').slice(0, 300);
const blockHint = (t) => (/captcha|cf-chl|challenge-platform|Attention Required|Just a moment|Access Denied|Request unsuccessful/i.test(t || '') ? 'kemungkinan halaman blokir/captcha' : undefined);
const clean = (s) => (s || '').replace(/\s+/g, ' ').trim();
const hhmm = (s) => { const m = String(s || '').match(/(\d{1,2})[:.](\d{2})/); return m ? `${m[1].padStart(2, '0')}:${m[2]}` : null; };
const STRIP_RE = /\b(imax|2d|reissue|re-release|xxi|infinity vision|(?:19|20)\d{2})\b/g;
const norm = (t) => (t || '').toLowerCase().replace(STRIP_RE, ' ').replace(/[^a-z0-9]/g, '');
const queryTitle = (t) => clean((t || '').toLowerCase().replace(/\([^)]*\)/g, ' ').replace(STRIP_RE, ' ').replace(/[^a-z0-9 ]/g, ' '));
const isAllCaps = (s) => s === s.toUpperCase() && /[A-Z]/.test(s);
const YT_RE = /(?:youtube(?:-nocookie)?\.com\/(?:embed\/|watch\?v=|v\/)|youtu\.be\/)([A-Za-z0-9_-]{11})/;
const FMT_RE = /\b(IMAX|4DX|SCREENX|SPHEREX|THE PREMIERE|PREMIERE|DOLBY ATMOS|DOLBY|VELVET|SWEETBOX|GOLD CLASS|2D|3D)\b/i;
const fmtOf = (t) => { const m = (t || '').match(FMT_RE); return m ? m[1].toUpperCase() : ''; };

// ---------- film store ----------
const films = [];
function findFilm(title) {
  const n = norm(title);
  if (!n) return null;
  return films.find((f) => f._n === n || (Math.min(f._n.length, n.length) >= 4 && (f._n.startsWith(n) || n.startsWith(f._n))));
}
function addRow(chain, judul, bioskop, fmt, times, yt) {
  if (!judul || !times) return;
  let f = findFilm(judul);
  if (!f) { f = { judul, _n: norm(judul), jaringan: [], showtimes: {}, imdb: null, yt_views: null, _yt: new Set() }; films.push(f); }
  if (!f.jaringan.includes(chain)) f.jaringan.push(chain);
  (f.showtimes[chain] ||= []).push([bioskop, fmt || '', times]);
  if (yt) f._yt.add(yt);
  if (isAllCaps(f.judul) && !isAllCaps(judul)) f.judul = judul;
}

// ---------- 1. XXI ----------
async function scrapeXXI() {
  const r = { source: 'XXI' };
  const idx = await http('https://21cineplex.com/theaters', { timeout: 60000, retries: 3 });
  r.index = { status: idx.status, ms: idx.ms, bytes: idx.text.length, server: idx.server, cf_ray: idx.cfray, cf_mitigated: idx.mitigated, title: clean((idx.text.match(/<title>([^<]*)/i) || [])[1]) };
  if (!idx.ok) return { ...r, ok: false, error: `index HTTP ${idx.status} ${idx.error || ''}`.trim(), snippet: snippet(idx.text), hint: blockHint(idx.text), rows: 0 };

  const $ = cheerio.load(idx.text);
  const links = new Map();
  $('a[href*="/theater/"]').each((_, a) => {
    const href = $(a).attr('href') || '';
    if (!/,(JKT|TGR)/i.test(href)) return;
    const abs = new URL(href, 'https://21cineplex.com/').href;
    const name = clean($(a).text());
    if (!links.get(abs)) links.set(abs, name);
  });
  for (const m of idx.text.matchAll(/["'](?:https?:\/\/(?:www\.)?21cineplex\.com)?(\/theater\/[^"'\s]*,(?:JKT|TGR)[^"'\s]*)["']/gi)) {
    const abs = new URL(m[1], 'https://21cineplex.com/').href;
    if (!links.has(abs)) links.set(abs, '');
  }
  r.theaters = links.size;
  if (!links.size) return { ...r, ok: false, error: 'tidak ada link /theater/ JKT/TGR', snippet: snippet(idx.text), hint: blockHint(idx.text), rows: 0 };

  const statuses = []; const failed = []; const ms = [];
  let withPanel = 0, noPanel = 0, rows = 0; const titles = new Set();
  await pool([...links], 6, async ([url, name]) => {
    const p = await http(url, { timeout: 60000, retries: 3 });
    statuses.push(p.status); ms.push(p.ms);
    if (!p.ok) { failed.push({ url, status: p.status, error: p.error, hint: blockHint(p.text) }); return; }
    const $p = cheerio.load(p.text);
    const slug = decodeURIComponent((url.split('/theater/')[1] || '').split(',')[0]).replace(/-/g, ' ');
    const bioskop = name || clean($p('h3').first().text()) || slug;
    const pane = $p('#myTabContent .tab-pane.active');
    if (!pane.length) { noPanel++; return; }
    withPanel++;
    pane.find('.list-movie').each((_, el) => {
      const $m = $p(el);
      const judul = clean($m.children('h3').first().text()) || clean($m.find('h3').first().text());
      if (!judul) return;
      let groups = $m.find('.time-cinema-theater');
      if (!groups.length) {
        const sib = $m.nextUntil('.list-movie');
        groups = sib.filter('.time-cinema-theater').add(sib.find('.time-cinema-theater'));
      }
      groups.each((_, g) => {
        const $g = $p(g);
        const times = $g.find('li').filter((_, li) => !$p(li).hasClass('closing'))
          .map((_, li) => hhmm($p(li).text())).get().filter(Boolean);
        if (!times.length) return;
        const fmt = fmtOf(clean($g.prevAll().first().text())) || fmtOf(clean($m.children().not('.time-cinema-theater').not('h3').text())) || '';
        addRow('XXI', judul, bioskop, fmt, [...new Set(times)].join(' '));
        rows++; titles.add(norm(judul));
      });
    });
  });
  const okPages = statuses.filter((s) => s === 200).length;
  return {
    ...r, ok: rows > 0, pages_ok: okPages, pages_failed: failed.length, with_panel: withPanel, no_panel_today: noPanel,
    status_hist: hist(statuses), avg_ms: Math.round(ms.reduce((a, b) => a + b, 0) / (ms.length || 1)),
    rows, films: titles.size, failed: failed.slice(0, 10),
  };
}

// ---------- 2. CGV ----------
function rscText(html) {
  let out = '';
  for (const m of html.matchAll(/self\.__next_f\.push\(\[1,("(?:[^"\\]|\\.)*")\]\)/g)) { try { out += JSON.parse(m[1]); } catch {} }
  return out;
}
function extractArrays(s, key) {
  const res = []; let idx = 0;
  while ((idx = s.indexOf(key, idx)) !== -1) {
    const start = s.indexOf('[', idx);
    let depth = 0, inStr = false, esc = false;
    for (let i = start; i < s.length; i++) {
      const ch = s[i];
      if (inStr) { if (esc) esc = false; else if (ch === '\\') esc = true; else if (ch === '"') inStr = false; continue; }
      if (ch === '"') inStr = true;
      else if (ch === '[' || ch === '{') depth++;
      else if (ch === ']' || ch === '}') { depth--; if (depth === 0) { res.push(s.slice(start, i + 1)); break; } }
    }
    idx = start + 1;
  }
  return res;
}
function parseCinemas(html) {
  const sources = [rscText(html), html.replace(/\\"/g, '"')];
  for (const s of sources) {
    for (const raw of extractArrays(s, '"cinemas":[')) {
      for (const cand of [raw, raw.replace(/\\\\/g, '\\')]) {
        try { const arr = JSON.parse(cand); if (Array.isArray(arr) && arr.length && arr[0] && 'name' in arr[0]) return arr; } catch {}
      }
    }
  }
  return null;
}

async function scrapeCGV() {
  const r = { source: 'CGV', coverage: 'default halaman (Jakarta, hari ini)' };
  const idx = await http('https://www.cgv.id/en/movies', { timeout: 45000, retries: 2 });
  r.index = { status: idx.status, ms: idx.ms, bytes: idx.text.length, server: idx.server, cf_ray: idx.cfray, cf_mitigated: idx.mitigated, title: clean((idx.text.match(/<title>([^<]*)/i) || [])[1]) };
  if (!idx.ok) return { ...r, ok: false, error: `index HTTP ${idx.status} ${idx.error || ''}`.trim(), snippet: snippet(idx.text), hint: blockHint(idx.text), rows: 0 };
  const hay = idx.text + rscText(idx.text);
  const names = new Map();
  for (const raw of extractArrays(rscText(idx.text), '"moviePlayings":[')) {
    try { for (const m of JSON.parse(raw)) if (m?.id) names.set(String(m.id), clean(m.name)); } catch {}
  }
  for (const m of hay.matchAll(/\/(?:en\/)?movies\/info\/([A-Za-z0-9_-]+)/g)) if (!names.has(m[1])) names.set(m[1], '');
  const ids = [...names.keys()];
  r.movies_listed = ids.length;
  if (!ids.length) {
    const $i = cheerio.load(idx.text);
    r.debug = {
      hrefs_movie: [...new Set($i('a[href*="movie"]').map((_, a) => $i(a).attr('href')).get())].slice(0, 30),
      rsc_len: rscText(idx.text).length,
      ctx: [...hay.matchAll(/movie/gi)].slice(0, 400).filter((_, i) => i % 40 === 0).map((m) => hay.slice(Math.max(0, m.index - 120), m.index + 160).replace(/\s+/g, ' ')),
      api_hosts: [...new Set([...hay.matchAll(/https?:\/\/[a-z0-9.-]*cgv[a-z0-9.-]*\/[^"'\s\\]{0,60}/gi)].map((m) => m[0]))].slice(0, 30),
      scripts: $i('script[src]').map((_, x) => $i(x).attr('src')).get().slice(0, 30),
    };
  }
  if (!ids.length) return { ...r, ok: false, error: 'tidak ada /en/movies/info/<id> di halaman daftar', snippet: snippet(idx.text), hint: blockHint(idx.text), rows: 0 };

  const statuses = []; const noJson = []; const pageSample = []; let rows = 0; const titles = new Set(); const cinemas = new Set();
  await pool(ids, 4, async (id) => {
    const url = `https://www.cgv.id/en/movies/info/${id}`;
    const p = await http(url, { timeout: 45000, retries: 2 });
    statuses.push(p.status);
    if (!p.ok) return;
    const $p = cheerio.load(p.text);
    let judul = clean($p('meta[property="og:title"]').attr('content') || $p('h1').first().text() || $p('title').text());
    judul = names.get(id) || judul.split(/\s[|\-–]\s/)[0].trim();
    const ytm = (p.text + rscText(p.text)).match(YT_RE);
    const arr = parseCinemas(p.text);
    if (!arr) { noJson.push(id); if (pageSample.length < 2) pageSample.push({ id, status: p.status, bytes: p.text.length, has_cinemas_key: (p.text + rscText(p.text)).includes('cinemas') }); return; }
    for (const c of arr) {
      const name = clean(c.name);
      for (const st of c.schedule_types || []) {
        const times = (st.schedules || []).map((s) => hhmm(s.start_time)).filter(Boolean);
        if (!times.length) continue;
        addRow('CGV', judul, name, clean(st.auditorium_type_name), [...new Set(times)].join(' '), ytm?.[1]);
        rows++; titles.add(norm(judul)); cinemas.add(name);
      }
    }
  });
  return { ...r, ok: rows > 0, pages_ok: statuses.filter((s) => s === 200).length, status_hist: hist(statuses), pages_without_cinemas_json: noJson.length, no_json_sample: pageSample, rows, films: titles.size, cinemas: cinemas.size, cinema_names: [...cinemas].slice(0, 40) };
}

// ---------- 3. Cinépolis ----------
const CINEPOLIS_TARGET = ['Blu Plaza', 'Kalibata City Square', 'Kebayoran Park Mall', 'Lippo Mall Nusantara', 'Mangga Dua Square', 'Pluit Village', 'Pondok Kelapa Town Square', 'Senayan Park', 'Tamini Square', 'The Park Pejaten', 'Maxxbox Lippo Village'];
const CINE_N = CINEPOLIS_TARGET.map((x) => x.toLowerCase().replace(/[^a-z0-9]/g, ''));

async function scrapeCinepolis() {
  const r = { source: 'Cinepolis', date: TODAY_DMY };
  const BASE = 'https://www.cinepolis.co.id';
  const idx = await http(`${BASE}/`, { jar: new Jar(), timeout: 45000, retries: 2 });
  r.index = { status: idx.status, ms: idx.ms, bytes: idx.text.length, server: idx.server, cf_ray: idx.cfray, cf_mitigated: idx.mitigated, title: clean((idx.text.match(/<title>([^<]*)/i) || [])[1]) };
  if (!idx.ok) return { ...r, ok: false, error: `index HTTP ${idx.status} ${idx.error || ''}`.trim(), snippet: snippet(idx.text), hint: blockHint(idx.text), rows: 0 };
  const movies = new Map();
  for (const m of idx.text.matchAll(/\/movies\/([^\/"'?#\s]+)\/([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})/gi)) {
    if (!movies.has(m[2].toLowerCase())) movies.set(m[2].toLowerCase(), m[1]);
  }
  r.movies_listed = movies.size;
  if (!movies.size) return { ...r, ok: false, error: 'tidak ada link /movies/<slug>/<uuid>/', snippet: snippet(idx.text), hint: blockHint(idx.text), rows: 0 };

  const pageSt = []; const postSt = []; const parseErr = []; const hashes = new Set();
  const allCinemas = new Set(); let rows = 0; const titles = new Set();
  await pool([...movies], 3, async ([uuid, slug]) => {
    const jar = new Jar(); // jar per film: server menyimpan "film terpilih" di session
    const pageUrl = `${BASE}/movies/${slug}/${uuid}/`;
    const p = await http(pageUrl, { jar, timeout: 45000, retries: 2 });
    pageSt.push(p.status);
    if (!p.ok) return;
    const $p = cheerio.load(p.text);
    let judul = clean($p('meta[property="og:title"]').attr('content') || $p('h1').first().text() || $p('title').text());
    judul = judul.split(/\s[|\-–]\s/)[0].trim() || slug.replace(/-/g, ' ');
    const ytm = p.text.match(YT_RE);
    const q = await http(`${BASE}/movie/movieSchedule.aspx/loadMovieScheduleTime`, {
      method: 'POST', jar, timeout: 45000, retries: 2,
      headers: { 'Content-Type': 'application/json; charset=utf-8', 'X-Requested-With': 'XMLHttpRequest', Accept: 'application/json, text/javascript, */*; q=0.01', Referer: pageUrl, Origin: BASE },
      body: JSON.stringify({ pMovieId: uuid, pCinemaId: '0', pScreenClass: '0', pSelDate: TODAY_DMY }),
    });
    postSt.push(q.status);
    if (!q.ok) return;
    let html = '';
    try {
      const d = JSON.parse(q.text);
      const inner = typeof d.d === 'string' ? JSON.parse(d.d) : d.d;
      html = inner?.DataObject?.strScheduleTimeData || '';
    } catch (e) { parseErr.push({ slug, err: String(e.message), snippet: snippet(q.text) }); return; }
    if (html) hashes.add(crypto.createHash('md5').update(html).digest('hex'));
    const $s = cheerio.load(html);
    $s('.accordion-item').each((_, it) => {
      const $it = $s(it);
      const bioskop = clean($it.find('h2').first().text());
      allCinemas.add(bioskop);
      const bn = bioskop.toLowerCase().replace(/[^a-z0-9]/g, '');
      if (!CINE_N.some((t) => bn.includes(t))) return;
      $it.find('.sch_wrap').each((_, w) => {
        const $w = $s(w);
        const times = $w.find('.sch_date a').map((_, a) => hhmm($s(a).text())).get().filter(Boolean);
        if (!times.length) return;
        addRow('Cinepolis', judul, bioskop, clean($w.find('.bld').first().text()), [...new Set(times)].join(' '), ytm?.[1]);
        rows++; titles.add(norm(judul));
      });
    });
  });
  return {
    ...r, ok: rows > 0, page_status_hist: hist(pageSt), post_status_hist: hist(postSt), parse_errors: parseErr.slice(0, 5),
    unique_schedule_responses: hashes.size, rows, films: titles.size,
    target_cinemas_found: CINEPOLIS_TARGET.filter((t, i) => [...allCinemas].some((c) => c.toLowerCase().replace(/[^a-z0-9]/g, '').includes(CINE_N[i]))),
    all_cinema_names_sample: [...allCinemas].slice(0, 60),
  };
}

// ---------- 4. IMDb ----------
async function streamTsv(url, onRow) {
  const t1 = Date.now();
  const res = await fetch(url, { headers: { 'User-Agent': UA } });
  if (!res.ok) return { status: res.status, rows: 0, ms: Date.now() - t1 };
  const rl = readline.createInterface({ input: Readable.fromWeb(res.body).pipe(createGunzip()), crlfDelay: Infinity });
  let n = 0;
  for await (const line of rl) { if (n++ === 0) continue; onRow(line.split('\t')); }
  return { status: res.status, rows: n - 1, ms: Date.now() - t1 };
}

async function imdbSuggest(q) {
  const enc = encodeURIComponent(q);
  for (const pre of [q[0], 'x']) {
    const r = await http(`https://v3.sg.media-imdb.com/suggestion/${pre}/${enc}.json`, { timeout: 15000, retries: 1, headers: { Accept: 'application/json' } });
    if (r.ok) { try { return { status: r.status, d: JSON.parse(r.text).d || [] }; } catch {} }
    if (pre === 'x') return { status: r.status, d: null };
  }
  return { status: 'error', d: null };
}

async function enrichIMDb() {
  const rep = { suggestion: {}, datasets: {} };
  const sugSt = [];
  await pool(films, 4, async (f) => {
    const q = queryTitle(f.judul);
    if (!q) return;
    const s = await imdbSuggest(q);
    sugSt.push(s.status);
    if (!s.d) return;
    const cands = s.d.filter((x) => x.id?.startsWith('tt') && (!x.qid || ['movie', 'tvMovie', 'video'].includes(x.qid)));
    let best = null, bestScore = -1;
    for (const c of cands) {
      const cn = norm(c.l);
      const tm = cn === f._n ? 3 : (Math.min(cn.length, f._n.length) >= 4 && (cn.startsWith(f._n) || f._n.startsWith(cn))) ? 2 : 0;
      if (!tm) continue;
      const yr = c.y && c.y >= YEAR - 2 ? 1 : 0;
      const sc = tm + yr;
      if (sc > bestScore) { bestScore = sc; best = c; }
    }
    if (best) f.imdb = { id: best.id, rating: null, votes: null, rank: best.rank ?? null, cast: best.s || null, director: null, year: best.y ?? null };
  });
  rep.suggestion = { status_hist: hist(sugSt), matched: films.filter((f) => f.imdb).length, of: films.length };

  // Fallback cocokkan judul via title.basics bila suggestion tidak memberi id
  const unmatched = films.filter((f) => !f.imdb);
  if (unmatched.length) {
    const byN = new Map(unmatched.map((f) => [f._n, f]));
    const cand = new Map(); // film -> [tconst,...]
    const st = await streamTsv('https://datasets.imdbws.com/title.basics.tsv.gz', (c) => {
      // tconst titleType primaryTitle originalTitle isAdult startYear ...
      if (c[1] !== 'movie' && c[1] !== 'tvMovie') return;
      const y = Number(c[5]); if (!(y >= YEAR - 3)) return;
      for (const t of [c[2], c[3]]) {
        const f = byN.get(norm(t));
        if (f) { (cand.get(f) || cand.set(f, []).get(f)).push({ id: c[0], y }); break; }
      }
    }).catch((e) => ({ status: 'error', error: String(e.message) }));
    rep.datasets.basics = st;
    for (const [f, list] of cand) f._cand = list;
  }

  const need = new Set();
  for (const f of films) { if (f.imdb) need.add(f.imdb.id); for (const c of f._cand || []) need.add(c.id); }
  const ratings = new Map();
  rep.datasets.ratings = await streamTsv('https://datasets.imdbws.com/title.ratings.tsv.gz', (c) => { if (need.has(c[0])) ratings.set(c[0], { rating: Number(c[1]), votes: Number(c[2]) }); })
    .catch((e) => ({ status: 'error', error: String(e.message) }));
  for (const f of films) {
    if (!f.imdb && f._cand) {
      const pick = f._cand.sort((a, b) => (ratings.get(b.id)?.votes || 0) - (ratings.get(a.id)?.votes || 0))[0];
      f.imdb = { id: pick.id, rating: null, votes: null, rank: null, cast: null, director: null, year: pick.y };
    }
    if (f.imdb && ratings.has(f.imdb.id)) Object.assign(f.imdb, ratings.get(f.imdb.id));
  }
  const ids = new Set(films.filter((f) => f.imdb).map((f) => f.imdb.id));
  const dirOf = new Map(); const needN = new Set();
  rep.datasets.crew = await streamTsv('https://datasets.imdbws.com/title.crew.tsv.gz', (c) => {
    if (ids.has(c[0]) && c[1] && c[1] !== '\\N') { const d = c[1].split(',').slice(0, 2); dirOf.set(c[0], d); d.forEach((x) => needN.add(x)); }
  }).catch((e) => ({ status: 'error', error: String(e.message) }));
  const names = new Map();
  if (needN.size) {
    rep.datasets.names = await streamTsv('https://datasets.imdbws.com/name.basics.tsv.gz', (c) => { if (needN.has(c[0])) names.set(c[0], c[1]); })
      .catch((e) => ({ status: 'error', error: String(e.message) }));
  }
  for (const f of films) if (f.imdb && dirOf.has(f.imdb.id)) f.imdb.director = dirOf.get(f.imdb.id).map((n) => names.get(n) || n).join(', ');
  rep.with_id = films.filter((f) => f.imdb).length;
  rep.with_rating = films.filter((f) => f.imdb?.rating != null).length;
  rep.with_director = films.filter((f) => f.imdb?.director).length;
  rep.ok = rep.datasets.ratings?.status === 200 && rep.datasets.crew?.status === 200;
  return rep;
}

// ---------- 5. YouTube ----------
async function enrichYouTube() {
  const st = []; let got = 0;
  const todo = films.filter((f) => f._yt.size);
  await pool(todo, 4, async (f) => {
    const id = [...f._yt][0];
    const r = await http(`https://www.youtube.com/watch?v=${id}`, { timeout: 20000, retries: 1, headers: { Cookie: 'CONSENT=YES+1' } });
    st.push(r.status);
    const m = r.text.match(/"videoDetails":\{.*?"viewCount":"(\d+)"/s);
    if (m) { f.yt_views = Number(m[1]); got++; }
    f.yt_id = id;
  });
  return { ok: got > 0, films_with_trailer_id: todo.length, views_found: got, status_hist: hist(st) };
}

// ---------- main ----------
async function timed(fn) { const t = Date.now(); try { const r = await fn(); return { ...r, sec: Math.round((Date.now() - t) / 1000) }; } catch (e) { return { ok: false, error: `exception: ${e.message}`, sec: Math.round((Date.now() - t) / 1000) }; } }

const [xxi, cgv, cine] = await Promise.all([timed(scrapeXXI), timed(scrapeCGV), timed(scrapeCinepolis)]);
const imdb = await timed(enrichIMDb);
const yt = await timed(enrichYouTube);

const outFilms = films.map(({ _n, _yt, _cand, ...f }) => f).sort((a, b) => a.judul.localeCompare(b.judul));
const report = {
  generated_at: GENERATED, total_sec: Math.round((Date.now() - T0) / 1000),
  pass: !!(xxi.ok && cgv.ok && cine.ok),
  sources: { XXI: xxi, CGV: cgv, Cinepolis: cine, IMDb: imdb, YouTube: yt },
  films_total: outFilms.length,
};
await fs.mkdir('data', { recursive: true });
await fs.writeFile('data/data.json', JSON.stringify({ generated_at: GENERATED, films: outFilms }, null, 1));
await fs.writeFile('data/report.json', JSON.stringify(report, null, 1));

const line = (name, s, count) => `| ${name} | ${s.ok ? '✅' : '❌'} | ${count} | ${s.sec ?? ''}s | ${s.error || ''} |`;
const md = [
  `## Cinema Watchlist — uji runner (${GENERATED})`,
  `Lulus (XXI+CGV+Cinépolis): **${report.pass ? 'YA' : 'TIDAK'}** · film: ${outFilms.length} · total ${report.total_sec}s`, '',
  '| Sumber | Status | Jumlah | Waktu | Catatan |', '|---|---|---|---|---|',
  line('XXI', xxi, `${xxi.rows ?? 0} jadwal, ${xxi.films ?? 0} film, ${xxi.pages_ok ?? 0}/${xxi.theaters ?? 0} halaman`),
  line('CGV', cgv, `${cgv.rows ?? 0} jadwal, ${cgv.films ?? 0} film, ${cgv.cinemas ?? 0} bioskop`),
  line('Cinépolis', cine, `${cine.rows ?? 0} jadwal, ${cine.films ?? 0} film`),
  line('IMDb', imdb, `${imdb.with_rating ?? 0} rating / ${imdb.with_id ?? 0} id`),
  line('YouTube', yt, `${yt.views_found ?? 0}/${yt.films_with_trailer_id ?? 0}`),
].join('\n');
console.log(md);
console.log(JSON.stringify(report.sources, null, 1));
if (process.env.GITHUB_STEP_SUMMARY) await fs.appendFile(process.env.GITHUB_STEP_SUMMARY, md + '\n');
