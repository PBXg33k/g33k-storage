// Names and errors come from file systems, so text is only ever set as text, never as HTML.
const $ = (s) => document.querySelector(s);
const DIRS = { up: 'Up', down: 'Down', lateral: 'Same rank', unknown: 'Unknown' };
const ARROWS = { up: '↑', down: '↓', lateral: '↔', unknown: '?' };
const state = { period: '30', kind: '', outcome: '', direction: '', src: '', dst: '' };
let zone = 'UTC', since = null, groups = [], ranks = {}, paged = false, next = '', generation = 0, feedGeneration = 0;

function el(tag, props = {}, ...kids) {
  const e = document.createElement(tag);
  for (const [k, v] of Object.entries(props)) {
    if (k === 'class') e.className = v;
    else if (k.startsWith('on')) e.addEventListener(k.slice(2), v);
    else if (v !== null && v !== undefined && v !== false) e.setAttribute(k, v);
  }
  e.append(...kids.flat(Infinity).filter((k) => k !== null && k !== undefined && k !== false && k !== ''));
  return e;
}
function svg(tag, attrs = {}, ...kids) {
  const e = document.createElementNS('http://www.w3.org/2000/svg', tag);
  for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v);
  e.append(...kids);
  return e;
}

// ---- formatting
const UNITS = ['B', 'KiB', 'MiB', 'GiB', 'TiB', 'PiB'];
function bytes(n) {
  let i = 0;
  while (n >= 1024 && i < UNITS.length - 1) { n /= 1024; i++; }
  if (n >= 1023.5 && i < UNITS.length - 1) { n /= 1024; i++; }
  return `${i === 0 || n >= 100 ? Math.round(n) : n.toFixed(n >= 10 ? 1 : 2).replace(/\.?0+$/, '')} ${UNITS[i]}`;
}
const num = (n) => n.toLocaleString('en');
const count = (n, one, many = one + 's') => `${num(n)} ${n === 1 ? one : many}`;
function dur(ms) {
  const s = Math.round(ms / 1000);
  if (s < 60) return `${s} s`;
  if (s < 3600) return `${Math.floor(s / 60)} min`;
  const h = Math.floor(s / 3600);
  return h < 48 ? `${h} h ${Math.floor((s % 3600) / 60)} min` : `${Math.floor(h / 24)} d ${h % 24} h`;
}
const when = (t) => new Intl.DateTimeFormat('en-GB', { timeZone: zone, day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit', ...(new Date(t).getFullYear() !== new Date().getFullYear() && { year: 'numeric' }) }).format(new Date(t));
const isoDay = (t) => new Intl.DateTimeFormat('en-CA', { timeZone: zone, year: 'numeric', month: '2-digit', day: '2-digit' }).format(t);
function addDays(day, n) { const d = new Date(day + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + n); return d.toISOString().slice(0, 10); }
const dayName = (d, o = { day: 'numeric', month: 'short' }) => new Intl.DateTimeFormat('en-GB', { timeZone: 'UTC', ...o }).format(new Date(d + 'T00:00:00Z'));
const byRank = (a, b) => (ranks[a] ?? 1e6) - (ranks[b] ?? 1e6) || a.localeCompare(b);

// ---- requests
class SessionEnded extends Error {}
async function api(path, params = {}) {
  const q = new URLSearchParams(Object.entries(params).filter(([, v]) => v));
  const r = await fetch(`api/v1/${path}?${q}`, { redirect: 'manual', headers: { Accept: 'application/json' } });
  // A proxy that wants a new sign-in redirects or refuses.
  if (r.type === 'opaqueredirect' || r.status === 401 || r.status === 403) throw new SessionEnded();
  if (!r.ok) throw new Error(`The server answered ${r.status}`);
  if (!(r.headers.get('content-type') || '').startsWith('application/json')) throw new SessionEnded();
  return r.json();
}
function banner(err) {
  const b = $('#banner');
  b.hidden = !err;
  if (err) b.firstElementChild.textContent = err instanceof SessionEnded ? 'Your session has ended.' : `Cannot load data, showing what was loaded before. ${err.message}.`;
}
$('#banner button').addEventListener('click', () => location.reload());

// ---- small parts
const badge = (cls, icon, text) => el('span', { class: `badge ${cls}`, 'data-icon': icon }, text);
const TIER_STATES = {
  OK: ['good', '✓', 'OK'], ABOVE_HIGH_WM: ['warning', '!', 'Above high watermark'], LOW_UNALLOCATED: ['warning', '!', 'Low unallocated space'],
  RESIZE_SLACK_AVAILABLE: ['active', 'i', 'Unused device space'], DEGRADED_RO: ['critical', '×', 'Read-only (degraded)'],
  UNMOUNTED: ['critical', '×', 'Not mounted'], MISSING: ['critical', '×', 'Missing'], TIMEOUT: ['critical', '×', 'No answer'],
  SLOW: ['warning', '!', 'Slow to answer'],
};
const RUN_STATES = {
  running: ['active', '▶', 'Running'], ok: ['good', '✓', 'Finished'], drained: ['good', '✓', 'Stopped gracefully'], time_limit: ['good', '✓', 'Stopped at time limit'], partial: ['warning', '!', 'Finished with failures'],
  cancelled: ['warning', '!', 'Cancelled'], interrupted: ['critical', '×', 'Interrupted'], failed: ['critical', '×', 'Failed'], start_failed: ['critical', '×', 'Failed to start'],
};
const stateBadge = (map, s) => badge(...(map[s] || ['warning', '!', s]));
const replace = (node, ...kids) => node.replaceChildren(...kids.flat(Infinity).filter(Boolean));
// rebuild keeps keyboard focus on the element with the same data-key.
function rebuild(node, ...kids) {
  const a = document.activeElement, key = node.contains(a) ? a.dataset.key : null;
  replace(node, ...kids);
  if (key) node.querySelector(`[data-key="${CSS.escape(key)}"]`)?.focus({ preventScroll: true });
}

// ---- tiers
function meter(label, pct, marks = []) {
  const m = el('div', { class: 'meter', role: 'img', 'aria-label': label });
  const fill = el('i');
  fill.style.width = `${Math.min(100, Math.max(0, pct))}%`;
  m.append(fill);
  for (const p of marks) { const b = el('b'); b.style.left = `calc(${p}% - 1px)`; m.append(b); }
  return m;
}
// Where a tier ends up once every pending move is done. Shown in grey when outdated, not hidden: still a hint.
// It is reached once current usage is within 0.25% of the capacity of it.
function projection(proj, t) {
  const p = proj?.tiers.find((x) => x.id === t.id);
  if (!p || !p.total_bytes || (!p.in_bytes && !p.out_bytes)) return null;
  const pct = (p.projected_bytes / p.total_bytes) * 100, left = p.projected_bytes - t.used_bytes;
  const reached = Math.abs(left) <= p.total_bytes * 0.0025;
  const text = `${pct.toFixed(1)}% after planned moves ` + (reached ? '· on target' : `(${left < 0 ? '−' : '+'}${bytes(Math.abs(left))} to go)`);
  const tip = `Planned ${when(proj.ts)}${proj.stale ? ' (outdated)' : ''}: ${bytes(p.in_bytes)} in (${count(p.moves_in, 'move')}), ` +
    `${bytes(p.out_bytes)} out (${count(p.moves_out, 'move')}). Usage once every pending move is done, without the per-run limit.`;
  return { pct, text, tip, cls: proj.stale ? 'proj stale' : reached ? 'proj reached' : 'proj' };
}
function tierCard(t, proj) {
  const card = el('div', { class: 'card' }, el('div', { class: 'row' }, el('span', { class: 'name' }, t.id), stateBadge(TIER_STATES, t.state)));
  if (t.error) { card.dataset.tier = t.id; card.append(el('p', { class: 'err' }, t.error)); return card; }
  const pct = t.total_bytes ? (t.used_bytes / t.total_bytes) * 100 : 0;
  const marks = t.read_only ? [] : [t.low_watermark_pct, t.high_watermark_pct].filter((p) => p > 0 && p < 100);
  const pr = projection(proj, t), bar = meter(`${pct.toFixed(1)}% used${pr ? `, ${pr.text}` : ''}`, pct, marks);
  bar.dataset.tier = t.id;
  if (pr) {
    const m = el('s', { class: pr.cls, title: pr.tip }, '▼');
    m.style.left = `${Math.min(100, Math.max(0, pr.pct))}%`;
    bar.append(m);
  }
  card.append(
    bar,
    el('div', { class: 'row sub' }, el('span', {}, `${bytes(t.used_bytes)} of ${bytes(t.total_bytes)}`), el('span', {}, `${pct.toFixed(1)}%`)),
    ...(pr ? [el('div', { class: `sub ${pr.cls}`, title: pr.tip }, `▼ ${pr.text}${proj.stale ? ` · outdated, planned ${when(proj.ts)}` : ''}`)] : []),
    el('div', { class: 'sub' }, [`${bytes(t.free_bytes)} free`, t.unallocated_bytes !== undefined && `${bytes(t.unallocated_bytes)} unallocated`, t.read_only && 'read-only', marks.length && `target ${t.low_watermark_pct}–${t.high_watermark_pct}%`].filter(Boolean).join(' · ')),
    ...(t.note ? [el('div', { class: 'sub' }, t.note)] : []));
  return card;
}
function groupCard(g, tiers) {
  const known = tiers.filter((t) => !t.error);
  return el('div', { class: 'card' },
    el('div', { class: 'row' }, el('span', { class: 'name' }, g.name), el('span', { class: 'sub' }, `${count(tiers.length, 'volume')}, shared capacity`)),
    el('div', { class: 'value' }, bytes(known.reduce((s, t) => s + t.used_bytes, 0))),
    known.length < tiers.length && el('p', { class: 'sub' }, 'Incomplete: not every volume answered'),
    tiers.map((t) => el('div', { class: 'row sub', 'data-tier': t.id }, el('span', {}, t.id + (t.read_only ? ' (read-only)' : '')),
      el('span', {}, t.error ? stateBadge(TIER_STATES, t.state) : bytes(t.used_bytes)))));
}

// ---- free space
function limitText(t) {
  switch (t.available_limit) {
    case 'read_only': return 'Read-only';
    case 'free': return 'Free space';
    case 'min_free': return `Keeps ${bytes(t.min_free_bytes)} free`;
    case 'min_file_size': return t.min_file_size > t.total_bytes ? 'Closed to new files' : `Only files from ${bytes(t.min_file_size)}`;
    case 'high_watermark': return `High watermark ${t.high_watermark_pct}%`;
    default: return t.available_limit || '';
  }
}
function freeRow(t) {
  const known = !t.error && t.available_bytes !== undefined;
  // Nobody can write to what is free on a read-only tier.
  const free = t.error ? null : t.available_limit === 'read_only' || t.read_only ? 0 : t.free_bytes;
  return { name: t.id, free, total: t.error ? null : t.total_bytes, avail: known ? t.available_bytes : null,
    note: t.error ? (TIER_STATES[t.state] || [])[2] || t.state : !known ? 'Not recorded yet' : limitText(t) };
}
// One figure for volumes that share a capacity: adding them up could count the same space twice.
function groupRow(g, tiers) {
  const rows = tiers.map(freeRow), missing = rows.some((r) => r.free === null), best = rows.reduce((a, b) => (b.avail ?? -1) > (a.avail ?? -1) ? b : a);
  const max = (key) => rows.some((r) => r[key] !== null) ? Math.max(...rows.map((r) => r[key] ?? 0)) : null;
  return { name: g.name, free: max('free'), total: null, avail: max('avail'), partial: { free: missing, avail: rows.some((r) => r.avail === null) },
    note: [best.avail === null ? 'Not known' : `${best.note} (${best.name})`, missing && 'not every volume answered'].filter(Boolean).join(', ') };
}
function showFree(u) {
  const grouped = new Set(groups.flatMap((g) => g.tiers));
  const rows = u.tiers.filter((t) => !grouped.has(t.id)).sort((a, b) => byRank(a.id, b.id)).map(freeRow), local = rows.length;
  for (const g of groups) {
    const ts = u.tiers.filter((t) => g.tiers.includes(t.id));
    if (ts.length) rows.push(groupRow(g, ts));
  }
  const totalOf = (rs, key) => rs.some((r) => r[key] !== null) ? rs.reduce((s, r) => s + (r[key] ?? 0), 0) : null;
  const incomplete = (rs, key) => rs.some((r) => r[key] === null || r.partial?.[key]);
  const amount = (n, part) => n === null ? '–' : (part ? 'at least ' : '') + bytes(n);
  const tile = (label, rs) => el('div', { class: 'card' }, el('div', { class: 'sub' }, label),
    el('div', { class: 'value' }, amount(totalOf(rs, 'avail'), incomplete(rs, 'avail'))),
    el('div', { class: 'sub' }, `available for moves · ${amount(totalOf(rs, 'free'), incomplete(rs, 'free'))} free`));
  const shared = rows.slice(local), tiles = rows.length ? [tile('Pool', rows)] : [];
  if (shared.length && local) tiles.push(tile(`Without ${shared.map((r) => r.name).join(', ')}`, rows.slice(0, local)), ...shared.map((r) => tile(r.name, [r])));
  replace($('#free-tiles'), tiles);
  $('#free').hidden = !rows.length;
  replace($('#free'), el('table', {},
    el('thead', {}, el('tr', {}, ['Tier', 'Available for moves', 'Free', 'Limited by'].map((h) => el('th', { scope: 'col' }, h)))),
    el('tbody', {}, rows.map((r) => el('tr', {}, el('th', { scope: 'row' }, r.name), el('td', {}, el('strong', {}, amount(r.avail, r.partial?.avail))),
      el('td', {}, amount(r.free, r.partial?.free), r.total > 0 && ` (${((r.free / r.total) * 100).toFixed(1)}%)`), el('td', {}, r.note))))));
  $('#free-note').textContent = !u.ts ? 'No usage has been recorded yet.' : [u.stale ? `⚠ Outdated: last recorded ${when(u.ts)}.` : `Recorded ${when(u.ts)}.`,
    'Available for moves is what the mover may still place on a tier, within its watermark and minimum free space.',
    ...shared.map((r) => `${r.name} is limited by its volumes’ own capacity here; what is left of the shared capacity is not measured.`)].join(' ');
}
function showTiers(u) {
  ranks = Object.fromEntries(u.tiers.map((t) => [t.id, t.rank]));
  const grouped = new Set(groups.flatMap((g) => g.tiers));
  const cards = u.tiers.filter((t) => !grouped.has(t.id)).sort((a, b) => byRank(a.id, b.id)).map((t) => tierCard(t, u.projection));
  for (const g of groups) {
    const ts = u.tiers.filter((t) => g.tiers.includes(t.id));
    if (ts.length) cards.push(groupCard(g, ts));
  }
  replace($('#tiers'), cards);
  showFree(u);
  $('#tiers-note').textContent = !u.ts ? 'No usage has been recorded yet.' : u.stale ? `⚠ Outdated: last recorded ${when(u.ts)}. A mount may not be answering.` : `Recorded ${when(u.ts)}. Marks show the low and high watermarks${u.projection ? ', ▼ the usage once every planned move is done' : ''}.`;
}

// ---- moves in flight: an arrow from tier to tier for every pair copying right now. Decoration only.
let flowPairs = [], flowSig = '';
function flows(moves = null) {
  if (moves) {
    const pairs = new Map();
    for (const m of moves) {
      const k = `${m.src}>${m.dst}`, p = pairs.get(k) || { src: m.src, dst: m.dst, dir: m.direction, n: 0, bytes: 0 };
      p.n++; p.bytes += m.size;
      pairs.set(k, p);
    }
    flowPairs = [...pairs.values()];
  }
  const sec = $('#tiers').parentElement, box = sec.getBoundingClientRect();
  const anchor = (id) => $('#tiers').querySelector(`[data-tier="${CSS.escape(id)}"]`);
  const lines = [];
  for (const p of flowPairs) {
    const ea = anchor(p.src), eb = anchor(p.dst);
    if (!ea || !eb || ea.closest('.card') === eb.closest('.card')) continue;
    const at = (e) => { const r = e.getBoundingClientRect(); return [r.left + r.width / 2 - box.left, r.top + r.height / 2 - box.top].map(Math.round); };
    lines.push({ ...p, a: at(ea), b: at(eb) });
  }
  const still = matchMedia('(prefers-reduced-motion: reduce)').matches;
  // Same picture: leave it alone, so the animation does not jump back on every refresh.
  const sig = JSON.stringify([still, lines.map((l) => [l.dir, l.n, l.a, l.b])]);
  if (sig === flowSig) return;
  flowSig = sig;
  let layer = sec.querySelector(':scope > svg.flows');
  if (!lines.length) { layer?.remove(); return; }
  if (!layer) { layer = svg('svg', { class: 'flows', 'aria-hidden': 'true' }); sec.append(layer); }
  layer.replaceChildren(...lines.map(({ a, b, n, dir, src, dst, bytes: size }) => {
    const dx = b[0] - a[0], dy = b[1] - a[1], len = Math.hypot(dx, dy) || 1, bend = Math.min(90, Math.max(28, len * .22));
    // Bend to the left of travel, so two opposite flows between the same tiers do not overlap.
    const c = [(a[0] + b[0]) / 2 + (dy / len) * bend, (a[1] + b[1]) / 2 - (dx / len) * bend];
    const d = `M${a}Q${c} ${b}`, g = svg('g', { class: `flow ${DIRS[dir] ? dir : 'unknown'}` });
    g.append(svg('title', {}, `${src} → ${dst}: ${count(n, 'move')}, ${bytes(size)}`), svg('path', { class: 'track', d }));
    const ang = Math.atan2(b[1] - c[1], b[0] - c[0]), head = (r, t) => [b[0] - 11 * Math.cos(ang + t) * r, b[1] - 11 * Math.sin(ang + t) * r].map((v) => v.toFixed(1));
    g.append(svg('path', { class: 'head', d: `M${b}L${head(1, .45)}L${head(.6, 0)}L${head(1, -.45)}Z` }));
    if (!still) {
      const k = Math.min(6, 2 + n), dur = Math.min(3, Math.max(1.2, len / 140));
      for (let i = 0; i < k; i++) {
        const begin = `${(-i * dur / k).toFixed(2)}s`;
        g.append(svg('circle', { class: 'dot', r: 3.5 },
          svg('animateMotion', { path: d, dur: `${dur}s`, begin, repeatCount: 'indefinite' }),
          svg('animate', { attributeName: 'opacity', values: '0;1;1;0', keyTimes: '0;.15;.8;1', dur: `${dur}s`, begin, repeatCount: 'indefinite' })));
      }
    }
    if (n > 1) {
      const mid = [.25 * a[0] + .5 * c[0] + .25 * b[0], .25 * a[1] + .5 * c[1] + .25 * b[1]];
      g.append(svg('text', { x: mid[0], y: mid[1] + 4, 'text-anchor': 'middle' }, `×${n}`));
    }
    return g;
  }));
}
new ResizeObserver(() => flows()).observe($('#tiers'));

// ---- runs
function activeItem(m) {
  const path = m.paths[0] ?? '', cut = path.lastIndexOf('/') + 1, copying = Math.max(0, Date.now() - new Date(m.started));
  return el('li', {},
    el('div', { class: 'row' },
      el('div', { class: 'path' }, el('div', { class: 'file' }, path.slice(cut)), cut > 0 && el('div', { class: 'dir' }, path.slice(0, cut))),
      el('span', { class: 'size' }, bytes(m.size))),
    el('div', { class: 'meta' },
      badge('', ARROWS[m.direction], DIRS[m.direction]),
      el('span', {}, `${m.src} → ${m.dst}`),
      el('span', {}, `copying ${dur(copying)}`),
      m.path_count > 1 && el('span', {}, `${num(m.path_count)} names`),
      m.rescue && el('span', {}, 'rescue copy')));
}
// ---- planning
const PLAN_PHASES = { starting: 'Loading heat data', scanning: 'Scanning tiers', planning: 'Planning moves', done: 'Plan done' };
const SLOW_DIR_MS = 60000;
const openBusy = new Set(); // tiers whose directory list is unfolded, kept across refreshes
function busyItem(b) {
  const path = b.dir ?? '', cut = path.lastIndexOf('/') + 1;
  return el('li', {},
    el('div', { class: 'row' },
      el('div', { class: 'path' }, el('div', { class: 'file' }, path.slice(cut) || path), cut > 0 && el('div', { class: 'dir' }, path.slice(0, cut))),
      b.for_ms >= SLOW_DIR_MS ? badge('warning', '!', `slow, ${dur(b.for_ms)}`) : el('span', { class: 'size' }, dur(b.for_ms))),
    el('div', { class: 'meta' }, el('span', {}, !b.entries ? 'listing the directory' : b.done ? `${num(b.done)} of ${count(b.entries, 'entry', 'entries')} handled` : count(b.entries, 'entry', 'entries'))));
}
function planTier(t) {
  const facts = [], out = [];
  let state;
  if (t.phase === 'done') state = `${count(t.files, 'file')}, ${count(t.dirs, 'dir')} in ${dur(t.elapsed_ms)}`;
  else if (t.phase === 'missing') state = 'Unavailable, not scanned';
  else if (t.phase === 'checking') state = 'Checking the mount';
  else if (t.phase === 'grouping') state = `Grouping ${count(t.files, 'file')} (walk took ${dur(t.walk_ms)})`;
  else state = `Scanning for ${dur(t.elapsed_ms)}`;
  out.push(el('div', { class: 'row' }, el('span', { class: 'name' }, t.id), el('span', { class: 'sub' }, state)));
  if (t.phase === 'scanning' || t.phase === 'grouping') {
    if (t.prev_files) {
      const pct = t.phase === 'grouping' ? 100 : Math.min(100, (t.files / t.prev_files) * 100);
      out.push(meter(`${pct.toFixed(0)}% of the files of the previous scan`, pct));
    }
    if (t.phase === 'scanning') {
      facts.push(t.prev_files ? `${num(t.files)} of ~${count(t.prev_files, 'file')}` : count(t.files, 'file'), count(t.dirs, 'dir'));
      if (t.workers > 1) facts.push(`${num(t.queue)} dirs queued`, `${num((t.busy || []).length)} of ${num(t.workers)} readers busy`);
      if (t.files_per_s) facts.push(`${num(Math.round(t.files_per_s))} files/s`);
    }
    if (t.eta_ms !== undefined) facts.push(`about ${dur(t.eta_ms)} left`);
    else if (t.prev_files && t.files >= t.prev_files) facts.push(`past the previous count (+${num(t.files - t.prev_files)}), time left unknown`);
    else if (!t.prev_files) facts.push('no previous scan, time left unknown');
    out.push(el('div', { class: 'meta' }, facts.map((f) => el('span', {}, f))));
  }
  const busy = t.busy || [];
  if (busy.length) {
    const slow = busy.filter((b) => b.for_ms >= SLOW_DIR_MS).length;
    const d = el('details', { ontoggle: (e) => (e.target.open ? openBusy.add(t.id) : openBusy.delete(t.id)), open: openBusy.has(t.id) },
      el('summary', {}, `${count(busy.length, 'directory', 'directories')} being read`, slow > 0 && ` · ${num(slow)} slow`),
      el('ul', { class: 'list busy' }, busy.map(busyItem)));
    out.push(d);
  }
  return el('li', {}, out);
}
function planning(pl) {
  if (!pl) return [el('p', { class: 'sub' }, 'Planning')];
  const head = [PLAN_PHASES[pl.phase] || pl.phase, pl.phase === 'planning' && `for ${dur(pl.phase_ms)}`,
    pl.eta_ms !== undefined ? `about ${dur(pl.eta_ms)} left` : 'time left unknown'].filter(Boolean).join(' · ');
  return [el('p', { class: 'sub' }, head),
    el('ul', { class: 'list', 'aria-label': 'Tier scans' }, pl.tiers.map(planTier)),
    el('p', { class: 'note plan-note' }, `Updated ${dur(Math.max(0, Date.now() - new Date(pl.ts)))} ago. Times left are estimates from each tier's previous scan and the rate of the last few minutes.`)];
}
function scanTimes(r) {
  if (!r.scan?.length) return null;
  const rows = [...r.scan].sort((a, b) => b.scan_ms + b.group_ms - (a.scan_ms + a.group_ms));
  return el('details', {}, el('summary', {}, `Plan ${dur(r.plan_ms)}, slowest scan ${rows[0].id} ${dur(rows[0].scan_ms + rows[0].group_ms)}`),
    el('div', { class: 'scroll' }, el('table', {},
      el('thead', {}, el('tr', {}, ['Tier', 'Files', 'Dirs', 'Walk', 'Grouping'].map((h) => el('th', {}, h)))),
      el('tbody', {}, rows.map((s) => el('tr', {}, el('td', {}, s.id), el('td', {}, num(s.files)), el('td', {}, num(s.dirs)), el('td', {}, dur(s.scan_ms)), el('td', {}, dur(s.group_ms))))),
      r.passes_ms !== undefined && el('tfoot', {}, el('tr', {}, el('td', {}, 'Planning passes'), el('td', {}), el('td', {}), el('td', {}, dur(r.passes_ms)), el('td', {}))))));
}
function progress(r) {
  const elapsed = Date.now() - new Date(r.started), active = r.active_moves || [];
  const head = [`since ${when(r.started)} (${dur(elapsed)})`, active.length > 1 && `${num(active.length)} parallel`].filter(Boolean).join(' · ');
  const out = [el('div', { class: 'row' }, stateBadge(RUN_STATES, 'running'), el('span', { class: 'sub' }, head))];
  if (r.planned_moves === undefined) return [...out, ...planning(r.planning)];
  const total = r.planned_bytes, pct = total ? (r.bytes_moved / total) * 100 : 0, moving = elapsed - r.plan_ms;
  out.push(meter(`${pct.toFixed(0)}% of planned bytes moved`, pct),
    el('div', { class: 'row sub' }, el('span', {}, `${bytes(r.bytes_moved)} of ${bytes(total)}`), el('span', {}, `${num(r.attempted)} of ${count(r.planned_moves, 'move')}`)));
  const bits = [];
  if (r.bytes_moved > 0 && moving > 60000) {
    const rate = r.bytes_moved / moving;
    bits.push(`${bytes(rate * 3600000)}/hour`);
    // Time depends on both size and number of files, and the rest can differ from what was moved so far.
    const left = [(total - r.bytes_moved) / rate, ((r.planned_moves - r.attempted) * moving) / Math.max(1, r.attempted)].map((t) => Math.max(0, t)).sort((a, b) => a - b);
    if (left[1] > 0) bits.push(left[1] < left[0] * 1.25 ? `about ${dur(left[1])} left` : `${dur(left[0])} to ${dur(left[1])} left (by size and by number of files)`);
  }
  if (r.failed) bits.push(count(r.failed, 'failure'));
  if (r.skipped_open + r.skipped_other) bits.push(`${num(r.skipped_open + r.skipped_other)} skipped`);
  if (bits.length) out.push(el('p', { class: 'sub' }, bits.join(' · ')));
  if (active.length) out.push(el('ul', { class: 'list', 'aria-label': 'Moves in progress' }, active.map(activeItem)));
  return out;
}
function runItem(r) {
  const facts = [];
  if (r.status !== 'start_failed') facts.push(`${bytes(r.bytes_moved)} in ${count(r.succeeded, 'move')}`);
  if (r.failed) facts.push(`${num(r.failed)} failed`);
  if (r.skipped_open) facts.push(`${num(r.skipped_open)} skipped (open)`);
  if (r.skipped_other) facts.push(`${num(r.skipped_other)} skipped`);
  if (r.duration_ms !== undefined) facts.push(dur(r.duration_ms));
  if (r.peak_concurrency > 1) facts.push(`up to ${num(r.peak_concurrency)} parallel`);
  if (r.trigger === 'manual') facts.push('started by hand');
  if (r.filter) facts.push(`filter: ${r.filter}`);
  // The service can fail after a run that did not, such as in a later step.
  const unit = r.service_result && r.service_result !== 'success' && !['failed', 'start_failed'].includes(r.status) ? `The service itself ended with “${r.service_result}” (${r.service_exit}).` : r.status === 'start_failed' ? `${r.service_result} (${r.service_exit})` : '';
  return el('li', {}, el('div', { class: 'row' }, el('span', { class: 'name' }, when(r.started)), stateBadge(RUN_STATES, r.status)),
    el('div', { class: 'meta' }, facts.map((f) => el('span', {}, f))),
    r.degraded_tiers.length > 0 && el('p', { class: 'sub' }, `Degraded tiers: ${r.degraded_tiers.join(', ')}`),
    r.error && el('p', { class: 'err' }, r.stage ? `${r.stage}: ${r.error}` : r.error), unit && el('p', { class: 'sub' }, unit), scanTimes(r));
}
function showRuns({ runs }) {
  const now = runs.find((r) => r.status === 'running');
  $('#run').hidden = !now;
  if (now) replace($('#run .card'), progress(now));
  replace($('#runs'), runs.length ? runs.map(runItem) : el('li', { class: 'empty' }, 'No runs recorded yet.'));
}

// ---- totals
function range() {
  if (state.period === 'all') return {};
  const to = isoDay(new Date());
  return { from: addDays(to, 1 - Number(state.period)), to };
}
const sum = (rows, key) => rows.reduce((s, r) => s + r[key], 0);
function showTotals(rows) {
  const moved = rows.filter((r) => r.outcome === 'moved');
  const tile = (key, label, rs, amount = true) => el('div', { class: `card ${key}` }, el('div', { class: 'sub' }, key && el('i', { class: 'key' }), label),
    el('div', { class: 'value' }, amount ? bytes(sum(rs, 'bytes')) : num(sum(rs, 'moves'))), el('div', { class: 'sub' }, amount ? count(sum(rs, 'moves'), 'move') : 'events'));
  const tiles = [];
  for (const d of Object.keys(DIRS)) {
    const rs = moved.filter((r) => r.direction === d);
    if (rs.length || d === 'up' || d === 'down') tiles.push(tile(d, { up: 'Promoted (up)', down: 'Demoted (down)', lateral: 'Same rank', unknown: 'Unknown direction' }[d], rs));
  }
  tiles.push(tile('', 'Failed', rows.filter((r) => r.outcome === 'failed'), false), tile('', 'Skipped', rows.filter((r) => r.outcome === 'skipped'), false));
  replace($('#totals'), tiles);
  const approx = sum(moved, 'approx_moves');
  $('#approx').hidden = !approx;
  $('#approx').textContent = `Includes ${count(approx, 'move')} from before ${since ? when(since) : 'events were recorded'}. These are approximate, and failed or skipped files were not recorded then.`;
}

// ---- moved over time
function buckets(rows) {
  const days = rows.map((r) => r.day).sort();
  if (!days.length) return [];
  const r = range(), from = r.from && state.period !== '365' ? r.from : days[0], to = r.to || isoDay(new Date());
  const span = (new Date(to) - new Date(from)) / 864e5 + 1;
  const unit = span <= 45 ? 'day' : span <= 400 ? 'week' : 'month';
  const keyOf = (d) => unit === 'day' ? d : unit === 'month' ? d.slice(0, 7) + '-01' : addDays(d, -((new Date(d + 'T00:00:00Z').getUTCDay() + 6) % 7));
  const map = new Map();
  for (let d = from; d <= to; d = addDays(d, 1)) {
    const k = keyOf(d);
    if (!map.has(k)) map.set(k, { key: k, unit, total: 0, moves: 0 });
  }
  for (const x of rows) {
    const b = map.get(keyOf(x.day));
    if (!b) continue;
    b[x.direction] = (b[x.direction] || 0) + x.bytes;
    b.total += x.bytes; b.moves += x.moves;
  }
  return [...map.values()];
}
const bucketName = (b) => b.unit === 'month' ? dayName(b.key, { month: 'long', year: 'numeric' }) : (b.unit === 'week' ? 'Week of ' : '') + dayName(b.key, { day: 'numeric', month: 'short', year: 'numeric' });
function niceStep(max) { // round steps in the unit shown
  const unit = 1024 ** Math.max(0, Math.floor(Math.log(Math.max(max, 1)) / Math.log(1024))), m = max / unit / 4;
  const p = 10 ** Math.floor(Math.log10(m));
  return unit * p * [1, 2, 2.5, 5, 10].find((f) => f * p >= m);
}
let lastDaily = [];
function showDaily(all) {
  lastDaily = all;
  const rows = all.filter((r) => r.outcome === 'moved'), bs = buckets(rows), box = $('#daily');
  const dirs = Object.keys(DIRS).filter((d) => rows.some((r) => r.direction === d));
  replace($('#legend'), dirs.length > 1 ? dirs.map((d) => el('li', { class: d }, el('i', { class: 'key' }), DIRS[d])) : []);
  replace($('#daily-table'), bs.length ? el('table', {},
    el('thead', {}, el('tr', {}, ['Period', ...dirs.map((d) => DIRS[d]), 'Moves'].map((h) => el('th', { scope: 'col' }, h)))),
    el('tbody', {}, bs.filter((b) => b.moves).reverse().map((b) => el('tr', {}, el('th', { scope: 'row' }, bucketName(b)), dirs.map((d) => el('td', {}, b[d] ? bytes(b[d]) : '–')), el('td', {}, num(b.moves)))))) : null);
  if (!bs.length) { rebuild(box, el('p', { class: 'empty' }, 'Nothing was moved in this period.')); return; }
  const W = Math.max(280, box.clientWidth), H = 220, L = 62, B = 24, T = 8, max = Math.max(...bs.map((b) => b.total), 1);
  const step = niceStep(max), top = Math.max(step, Math.ceil(max / step - 1e-9) * step), y = (v) => T + (H - T - B) * (1 - v / top);
  const band = (W - L) / bs.length, bw = Math.max(1, Math.min(24, band - Math.min(2, band * .25)));
  const s = svg('svg', { viewBox: `0 0 ${W} ${H}`, height: H, role: 'group', 'aria-label': 'Bytes moved over time, by direction' });
  for (let v = 0; v <= top * 1.001; v += step) {
    s.append(svg('line', { class: v ? 'grid' : 'base', x1: L, x2: W, y1: y(v), y2: y(v) }), svg('text', { x: L - 8, y: y(v) + 4, 'text-anchor': 'end' }, bytes(v)));
  }
  const every = Math.ceil(bs.length / Math.max(1, Math.floor((W - L) / 64)));
  bs.forEach((b, i) => {
    const x = L + i * band, cx = x + band / 2;
    const g = svg('g', { 'data-key': b.key, role: 'img', tabindex: 0, 'aria-label': `${bucketName(b)}: ${dirs.filter((d) => b[d]).map((d) => `${DIRS[d]} ${bytes(b[d])}`).join(', ') || 'nothing moved'}` });
    g.append(svg('rect', { class: 'hit', x, y: T, width: band, height: H - T - B }));
    let base = 0;
    const present = dirs.filter((d) => b[d]);
    present.forEach((d, j) => {
      const y1 = y(base + b[d]), y0 = y(base) - (j ? 2 : 0), h = Math.max(.75, y0 - y1), x0 = cx - bw / 2;
      const r = j === present.length - 1 ? Math.min(4, bw / 2, h) : 0; // only the data end is round
      g.append(svg('path', { class: `bar ${d}`, d: `M${x0},${y0}V${y0 - h + r}Q${x0},${y0 - h} ${x0 + r},${y0 - h}H${x0 + bw - r}Q${x0 + bw},${y0 - h} ${x0 + bw},${y0 - h + r}V${y0}Z` }));
      base += b[d];
    });
    const show = (ev) => tip(ev, g, bucketName(b), [...dirs.filter((d) => b[d]).map((d) => [d, bytes(b[d]), DIRS[d]]), ['', num(b.moves), b.moves === 1 ? 'move' : 'moves']]);
    g.addEventListener('pointermove', show); g.addEventListener('focus', show);
    g.addEventListener('pointerleave', hideTip); g.addEventListener('blur', hideTip);
    s.append(g);
    if (i % every === 0 && (cx < W - 24 || bs.length === 1)) s.append(svg('text', { x: cx, y: H - 6, 'text-anchor': 'middle' }, b.unit === 'month' ? dayName(b.key, { month: 'short', year: '2-digit' }) : dayName(b.key)));
  });
  hideTip();
  rebuild(box, s);
}
function tip(ev, g, title, rows) {
  const t = $('#tip');
  replace(t, el('div', {}, title), rows.map(([d, v, label]) => el('div', { class: d }, d && el('i', { class: 'line' }), el('strong', {}, v), label)));
  t.hidden = false;
  const r = g.getBoundingClientRect(), x = ev.clientX ?? r.left + r.width / 2, yy = ev.clientY ?? r.top + r.height / 3;
  t.style.left = `${Math.max(8, Math.min(innerWidth - t.offsetWidth - 8, x + 14))}px`;
  t.style.top = `${Math.max(8, Math.min(innerHeight - t.offsetHeight - 8, yy + 14))}px`;
}
const hideTip = () => { $('#tip').hidden = true; };
let resizeTimer;
addEventListener('resize', () => { clearTimeout(resizeTimer); resizeTimer = setTimeout(() => showDaily(lastDaily), 150); });
addEventListener('keydown', (e) => { if (e.key === 'Escape') hideTip(); });

// ---- matrix
function showMatrix(rows) {
  if (!rows.length) { rebuild($('#matrix'), el('p', { class: 'empty' }, 'Nothing was moved in this period.')); return; }
  const cells = new Map();
  for (const r of rows) { // one tier can have had several ranks over time
    const k = JSON.stringify([r.src, r.dst]), c = cells.get(k) || { bytes: 0, moves: 0 };
    c.bytes += r.bytes; c.moves += r.moves;
    cells.set(k, c);
  }
  const srcs = [...new Set(rows.map((r) => r.src))].sort(byRank), dsts = [...new Set(rows.map((r) => r.dst))].sort(byRank);
  const max = Math.max(...[...cells.values()].map((c) => c.bytes), 1);
  const total = (rs) => el('td', { class: 'total' }, bytes(sum(rs, 'bytes')), el('small', {}, count(sum(rs, 'moves'), 'move')));
  rebuild($('#matrix'), el('table', {},
    el('thead', {}, el('tr', {}, el('th', { scope: 'col' }, 'From ↓ to →'), dsts.map((d) => el('th', { scope: 'col' }, d)), el('th', { scope: 'col' }, 'All out'))),
    el('tbody', {}, srcs.map((s) => el('tr', {}, el('th', { scope: 'row' }, s), dsts.map((d) => {
      const c = cells.get(JSON.stringify([s, d]));
      if (!c) return el('td', { class: 'self' }, s === d ? '·' : '–');
      const b = el('button', { type: 'button', 'data-key': `${s}>${d}`, 'aria-label': `${s} to ${d}: ${bytes(c.bytes)}, ${count(c.moves, 'move')}. Show its moves`, onclick: () => pick(s, d) }, bytes(c.bytes), el('small', {}, count(c.moves, 'move')));
      b.style.setProperty('--w', Math.sqrt(c.bytes / max));
      return el('td', {}, b);
    }), total(rows.filter((r) => r.src === s)))),
    el('tr', {}, el('th', { scope: 'row' }, 'All in'), dsts.map((d) => total(rows.filter((r) => r.dst === d))), total(rows)))));
}
function pick(src, dst) {
  Object.assign(state, { src, dst, outcome: 'moved', direction: '' });
  syncForms();
  loadFeed(true);
  $('#moves-h').scrollIntoView({ behavior: matchMedia('(prefers-reduced-motion: reduce)').matches ? 'auto' : 'smooth' });
}

// ---- events
const SKIPS = { open: 'in use', tier_unavailable: 'tier unavailable', stopped: 'stopped', no_space: 'not enough space', stale: 'changed since plan' };
function moveItem(m) {
  const path = m.paths[0] ?? '', cut = path.lastIndexOf('/') + 1;
  const result = m.outcome === 'failed' ? badge('critical', '×', 'Failed') : m.outcome === 'skipped' ? badge('warning', '!', `Skipped: ${SKIPS[m.skip] || m.skip}`) : badge('', ARROWS[m.direction], DIRS[m.direction]);
  const facts = [['Cause', m.kind], ['Reason', m.reason], ['Rule', m.rule], ['Took', m.duration_ms !== undefined && dur(m.duration_ms)], ['Run', !m.approx && m.run_id], ['Time', new Date(m.ts).toISOString()]];
  return el('li', { 'data-id': m.id }, el('details', {}, el('summary', { 'data-key': m.id },
    el('div', { class: 'row' }, el('div', { class: 'path' }, el('div', { class: 'file' }, path.slice(cut)), cut > 0 && el('div', { class: 'dir' }, path.slice(0, cut))), el('span', { class: 'size' }, bytes(m.size))),
    el('div', { class: 'meta' }, result, el('span', {}, `${m.src} → ${m.dst}`), el('time', { datetime: m.ts }, when(m.ts)), m.path_count > 1 && el('span', {}, `${num(m.path_count)} names`), m.rescue && el('span', {}, 'rescue copy'), m.approx && el('span', {}, 'approximate')),
    m.error && el('p', { class: 'err' }, m.error)),
  el('dl', {}, facts.filter(([, v]) => v).map(([k, v]) => [el('dt', {}, k), el('dd', {}, String(v))]),
    m.path_count > 1 && [el('dt', {}, 'Names'), el('dd', { class: 'path' }, m.paths.map((p) => el('div', {}, p)), m.path_count > m.paths.length && `and ${num(m.path_count - m.paths.length)} more`)])));
}
async function loadFeed(reset) {
  const gen = reset ? ++feedGeneration : feedGeneration;
  const { outcome, direction, src, dst, kind } = state;
  const more = $('#more');
  more.disabled = true;
  try {
    const r = await api('moves', { ...range(), outcome, direction, src, dst, kind, limit: 50, before: reset ? '' : next });
    if (gen !== feedGeneration) return;
    const list = $('#moves'), items = r.moves.map(moveItem);
    if (reset) {
      const open = new Set([...list.querySelectorAll('li:has(details[open])')].map((li) => li.dataset.id));
      for (const li of items) if (open.has(li.dataset.id)) li.querySelector('details').open = true;
      rebuild(list, items.length ? items : el('li', { class: 'empty' }, 'No matching events.'));
    } else list.append(...items);
    paged = !reset;
    next = r.next || '';
    more.hidden = !next;
  } catch (e) { if (gen === feedGeneration) banner(e); } finally { if (gen === feedGeneration) more.disabled = false; }
}
$('#more').addEventListener('click', () => loadFeed(false));

// ---- loading
async function loadScoped(feed = true) {
  const gen = ++generation, q = { ...range(), kind: state.kind };
  $('#scoped').classList.add('loading');
  try {
    const [summary, daily, matrix] = await Promise.all([api('summary', q), api('daily', q), api('matrix', q), feed && loadFeed(true)]);
    if (gen !== generation) return;
    showTotals(summary); showDaily(daily); showMatrix(matrix);
  } finally { if (gen === generation) $('#scoped').classList.remove('loading'); }
}
async function loadNow() {
  const [status, usage, runs] = await Promise.all([api('status'), api('usage'), api('runs', { limit: 15 })]);
  zone = status.timezone; since = status.recorded_since; groups = status.groups || [];
  replace($('#health'), status.ok ? badge('good', '✓', `Up to date, ${when(status.last_scan)}`) : badge('critical', '×', `Not reading events: ${status.ingest_error || 'starting'}`));
  $('#foot').textContent = [`Days and times: ${zone}`, since && `recorded since ${when(since)}`, status.bad_lines && `${count(status.bad_lines, 'unreadable line')} skipped`, status.prune_error && `clean-up failed: ${status.prune_error}`].filter(Boolean).join(' · ');
  showTiers(usage); showRuns(runs);
  flows(runs.runs.find((r) => r.status === 'running')?.active_moves || []);
}
function options(sel, values) {
  const keep = sel.value;
  sel.replaceChildren(sel.options[0], ...values.map((v) => el('option', { value: v }, v)));
  sel.value = values.includes(keep) ? keep : '';
}
async function loadOptions() {
  const [kinds, matrix] = await Promise.all([api('summary'), api('matrix')]);
  options($('[name=kind]'), [...new Set(kinds.map((r) => r.kind))].sort());
  const tiers = [...new Set([...Object.keys(ranks), ...matrix.flatMap((r) => [r.src, r.dst])])].sort(byRank);
  for (const n of ['src', 'dst']) options($(`[name=${n}]`), tiers);
  syncForms();
}

// ---- filters, kept in the address so a view can be bookmarked
function syncForms() {
  for (const [k, v] of Object.entries(state)) {
    const s = $(`[name=${k}]`);
    if (v && ![...s.options].some((o) => o.value === v)) state[k] = k === 'period' ? '30' : ''; // not there any more
    s.value = state[k];
  }
  const q = new URLSearchParams(Object.entries(state).filter(([k, v]) => v && !(k === 'period' && v === '30')));
  history.replaceState(null, '', q.size ? `#${q}` : location.pathname + location.search);
}
for (const [k, v] of new URLSearchParams(location.hash.slice(1))) if (k in state) state[k] = v;
for (const f of ['#filters', '#feed-filters']) {
  $(f).addEventListener('submit', (e) => e.preventDefault());
  $(f).addEventListener('change', (e) => {
    state[e.target.name] = e.target.value;
    syncForms();
    f === '#filters' ? loadScoped().catch(banner) : loadFeed(true);
  });
}

let tick = 0, busy = false;
async function refresh() {
  if (document.hidden || busy) return;
  busy = true;
  try {
    const n = tick++;
    await loadNow();
    if (n === 0) await loadOptions();
    // Pages loaded by hand stay as they are.
    if (n % 4 === 0) await loadScoped(!paged);
    banner(null);
  } catch (e) { banner(e); if (tick === 1) tick = 0; } finally { busy = false; }
}
document.addEventListener('visibilitychange', refresh);
setInterval(refresh, 15000);
refresh();
