'use strict';

/* =====================================================================
   helpers
   ===================================================================== */
const $ = (s, root = document) => root.querySelector(s);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const esc = (s) => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
const short = (s, n = 8) => (s && s.length > n ? s.slice(0, n) : s || '');
const rid = () => Math.random().toString(36).slice(2, 10);

function el(tag, attrs, ...kids) {
  const n = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v === undefined || v === null || v === false) continue;
    if (k === 'class') n.className = v;
    else if (k === 'html') n.innerHTML = v;
    else if (k.startsWith('on')) n.addEventListener(k.slice(2), v);
    else n.setAttribute(k, v === true ? '' : v);
  }
  for (const c of kids.flat()) {
    if (c === null || c === undefined || c === false) continue;
    n.append(c.nodeType ? c : document.createTextNode(String(c)));
  }
  return n;
}

// put replaces the children of node, skipping empty values.
function put(node, ...kids) {
  node.replaceChildren(...kids.flat().filter((c) => c !== null && c !== undefined && c !== false));
}

const SVGNS = 'http://www.w3.org/2000/svg';
function svg(tag, attrs, ...kids) {
  const n = document.createElementNS(SVGNS, tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (k === 'class') n.setAttribute('class', v);
    else if (k === 'text') n.textContent = v;
    else n.setAttribute(k, v);
  }
  for (const c of kids.flat()) if (c) n.append(c);
  return n;
}

function jsonHTML(v) {
  const s = typeof v === 'string' ? v : JSON.stringify(v, null, 2);
  return esc(s ?? '').replace(
    /("(\\u[a-fA-F0-9]{4}|\\[^u]|[^\\"])*"(\s*:)?|\b(true|false)\b|\bnull\b|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)/g,
    (m) => {
      let c = 'j-num';
      if (m.startsWith('"')) c = m.trimEnd().endsWith(':') ? 'j-key' : 'j-str';
      else if (m === 'true' || m === 'false') c = 'j-bool';
      else if (m === 'null') c = 'j-null';
      return `<span class="${c}">${m}</span>`;
    });
}

function clock(d) {
  const t = d instanceof Date ? d : new Date(d);
  return t.toLocaleTimeString('ru-RU', { hour12: false }) + '.' + String(t.getMilliseconds()).padStart(3, '0');
}

/* =====================================================================
   model of the system
   ===================================================================== */
const SERVICES = [
  { id: 'order', label: 'order' },
  { id: 'inventory-1', label: 'inventory-1' },
  { id: 'inventory-2', label: 'inventory-2' },
  { id: 'payment', label: 'payment' },
  { id: 'catalog', label: 'catalog' },
  { id: 'channel-sync', label: 'channel-sync' },
  { id: 'marketplace', label: 'marketplace' },
];

// Topology nodes (SVG coordinates, viewBox 1000 x 420).
const NODES = {
  clients:      { x: 110, y: 12,  w: 170, h: 46, title: 'Клиенты', sub: 'сайт · касса · REST', ext: true },
  etcd:         { x: 330, y: 12,  w: 160, h: 46, title: 'etcd ×3 (Raft)', sub: 'выбор лидера', ext: true },
  marketplace:  { x: 890, y: 12,  w: 160, h: 46, title: 'Kaspi / сайт', sub: 'marketplace-mock', ext: true, svc: ['marketplace'] },
  order:        { x: 110, y: 104, w: 160, h: 70, title: 'order', sub: 'PG primary + replica', svc: ['order'] },
  inventory:    { x: 330, y: 104, w: 160, h: 70, title: 'inventory ×2', sub: 'PG 2 шарда', svc: ['inventory-1', 'inventory-2'] },
  payment:      { x: 530, y: 104, w: 160, h: 70, title: 'payment', sub: 'PG ledger, SERIALIZABLE', svc: ['payment'] },
  catalog:      { x: 720, y: 104, w: 160, h: 70, title: 'catalog', sub: 'MongoDB replica set', svc: ['catalog'] },
  'channel-sync': { x: 890, y: 104, w: 160, h: 70, title: 'channel-sync', sub: 'retry · breaker · DLQ', svc: ['channel-sync'] },
};

// Kafka topics: who writes, who reads. Order chosen to keep the lines short.
const TOPICS = [
  { name: 'order.events',     color: '#4c9aff', from: 'order',        to: ['inventory'] },
  { name: 'inventory.events', color: '#3fb950', from: 'inventory',    to: ['order'] },
  { name: 'payment.commands', color: '#a371f7', from: 'order',        to: ['payment'] },
  { name: 'payment.events',   color: '#db61a2', from: 'payment',      to: ['order'] },
  { name: 'stock.changes',    color: '#39c5cf', from: 'inventory',    to: ['catalog', 'channel-sync'] },
  { name: 'product.catalog',  color: '#d29922', from: 'inventory',    to: ['catalog'] },
  { name: 'stock.sync.dlq',   color: '#f85149', from: 'channel-sync', to: [] },
];
const TOPIC = Object.fromEntries(TOPICS.map((t, i) => [t.name, Object.assign(t, { i, x: 22 + i * 138 + 64, count: 0 })]));
const PILL_Y = 246, PILL_H = 80;

/* =====================================================================
   topology drawing and animation
   ===================================================================== */
const topo = $('#topology');
const nodeEls = {};
const topicEls = {};
let dotLayer;
let brokerEls = [];

function bottom(n, dx = 0) { return [n.x + dx, n.y + n.h]; }


function drawTopology() {
  const links = svg('g');
  const add = (d, cls = 'link', extra = {}) => links.append(svg('path', Object.assign({ d, class: cls }, extra)));
  const label = (x, y, t, anchor = 'start') => links.append(svg('text', { x, y, class: 'link-label', 'text-anchor': anchor, text: t }));

  // synchronous links
  add(`M110,58 L110,104`); label(116, 85, 'REST + Idempotency-Key');
  add(`M330,58 L330,104`, 'link dashed'); label(336, 85, 'lease, fencing');
  add(`M870,58 L870,104`); add(`M910,58 L910,104`, 'link dashed');
  label(864, 85, 'push', 'end'); label(916, 85, 'webhook');
  add(`M190,139 L250,139`, 'link dashed'); label(220, 132, 'gRPC', 'middle');

  // faint lines from producers to topics and from topics to consumers
  for (const t of TOPICS) {
    const p = NODES[t.from];
    links.append(svg('path', { d: routeD(bottom(p, off(t)), [t.x, PILL_Y]), stroke: t.color, 'stroke-opacity': .16, 'stroke-width': 1.5, fill: 'none' }));
    for (const c of t.to) {
      links.append(svg('path', { d: routeD(bottom(NODES[c], off(t)), [t.x, PILL_Y]), stroke: t.color, 'stroke-opacity': .16, 'stroke-width': 1.5, fill: 'none', 'stroke-dasharray': '3 4' }));
    }
  }
  topo.append(links);

  // Kafka band
  const band = svg('g');
  band.append(svg('rect', { x: 8, y: 208, width: 984, height: 204, rx: 12, class: 'band' }));
  band.append(svg('text', { x: 24, y: 232, class: 'band-title', text: 'Apache Kafka · 3 брокера (KRaft) · Protobuf · ключ = orderId / sku, значит одна партиция и порядок событий' }));
  for (const t of TOPICS) {
    const g = svg('g', { class: 'topic' });
    g.append(svg('rect', { x: t.x - 64, y: PILL_Y, width: 128, height: PILL_H, rx: 8 }));
    g.append(svg('rect', { x: t.x - 64, y: PILL_Y, width: 128, height: 4, rx: 2, fill: t.color, stroke: 'none' }));
    g.append(svg('text', { x: t.x, y: PILL_Y + 22, 'text-anchor': 'middle', class: 'tname', text: t.name }));
    const cnt = svg('text', { x: t.x, y: PILL_Y + 50, 'text-anchor': 'middle', class: 'tcount', text: '0' });
    const last = svg('text', { x: t.x, y: PILL_Y + 69, 'text-anchor': 'middle', class: 'tlast', text: '' });
    g.append(cnt, last);
    band.append(g);
    topicEls[t.name] = { g, cnt, last };
  }
  band.append(svg('text', { x: 24, y: 360, class: 'link-label', text: 'RF=3 · min.insync.replicas=2 · acks=all' }));
  band.append(svg('text', { x: 24, y: 377, class: 'link-label', text: 'outbox relay публикует, consumer group читает,' }));
  band.append(svg('text', { x: 24, y: 394, class: 'link-label', text: 'offset коммитится после обработки' }));
  brokerEls = [0, 1, 2].map((i) => {
    const x = 380 + i * 160;
    const g = svg('g', { class: 'node' });
    g.append(svg('rect', { x, y: 348, width: 145, height: 50, rx: 8 }));
    g.append(svg('text', { x: x + 72, y: 369, 'text-anchor': 'middle', class: 'title', text: `kafka-${i + 1}` }));
    const sub = svg('text', { x: x + 72, y: 387, 'text-anchor': 'middle', class: 'sub', text: '' });
    g.append(sub);
    band.append(g);
    return { g, sub };
  });
  topo.append(band);

  // nodes
  for (const [id, n] of Object.entries(NODES)) {
    const g = svg('g', { class: 'node' + (n.ext ? ' ext' : '') });
    g.append(svg('rect', { x: n.x - n.w / 2, y: n.y, width: n.w, height: n.h, rx: 9 }));
    const tY = n.h > 50 ? n.y + 30 : n.y + 20;
    g.append(svg('text', { x: n.x, y: tY, 'text-anchor': 'middle', class: 'title', text: n.title }));
    const sub = svg('text', { x: n.x, y: tY + 18, 'text-anchor': 'middle', class: 'sub', text: n.sub });
    g.append(sub);
    topo.append(g);
    nodeEls[id] = { g, sub };
  }
  dotLayer = svg('g');
  topo.append(dotLayer);
}

function off(t) { return (t.i - 3) * 7; }
function route(from, to) { return [from, [from[0], from[1] + 22], [to[0], to[1] - 16], to]; }
function routeD(from, to) { return 'M' + route(from, to).map((p) => p.join(',')).join(' L'); }

let liveDots = 0;
function animate(points, color, dur = 650) {
  if (document.hidden || liveDots > 80) return Promise.resolve();
  liveDots++;
  return new Promise((resolve) => {
    const c = svg('circle', { r: 5.5, fill: color, cx: points[0][0], cy: points[0][1] });
    c.style.filter = `drop-shadow(0 0 5px ${color})`;
    dotLayer.append(c);
    const seg = [];
    let total = 0;
    for (let i = 1; i < points.length; i++) {
      const d = Math.hypot(points[i][0] - points[i - 1][0], points[i][1] - points[i - 1][1]);
      seg.push(d);
      total += d;
    }
    const t0 = performance.now();
    const frame = (now) => {
      const t = Math.min(1, (now - t0) / dur);
      const e = t < .5 ? 2 * t * t : 1 - Math.pow(-2 * t + 2, 2) / 2;
      let dist = e * total, i = 0;
      while (i < seg.length - 1 && dist > seg[i]) { dist -= seg[i]; i++; }
      const k = seg[i] ? dist / seg[i] : 0;
      c.setAttribute('cx', points[i][0] + (points[i + 1][0] - points[i][0]) * k);
      c.setAttribute('cy', points[i][1] + (points[i + 1][1] - points[i][1]) * k);
      if (t < 1) requestAnimationFrame(frame);
      else { c.remove(); liveDots--; resolve(); }
    };
    requestAnimationFrame(frame);
  });
}

function flash(elm) {
  elm.classList.add('flash');
  clearTimeout(elm._t);
  elm._t = setTimeout(() => elm.classList.remove('flash'), 450);
}

async function animateEvent(e) {
  const t = TOPIC[e.topic];
  if (!t) return;
  const p = NODES[t.from];
  flash(nodeEls[t.from].g);
  await animate(route(bottom(p, off(t)), [t.x, PILL_Y]), t.color);
  flash(topicEls[t.name].g);
  await Promise.all(t.to.map(async (c) => {
    await animate(route(bottom(NODES[c], off(t)), [t.x, PILL_Y]).reverse(), t.color);
    flash(nodeEls[c].g);
    if (c === 'channel-sync' && t.name === 'stock.changes') {
      await animate([[870, 104], [870, 58]], '#e6edf3', 350);
      flash(nodeEls.marketplace.g);
    }
  }));
}

const httpPaths = {
  order: [[110, 58], [110, 104]],
  grpc: [[190, 139], [250, 139]],
  webhook: [[910, 58], [910, 104]],
  syncToOrder: [[810, 160], [780, 192], [190, 192], [190, 160]],
};
async function animateHttp(kind) {
  if (kind === 'order') {
    await animate(httpPaths.order, '#e6edf3', 380);
    flash(nodeEls.order.g);
    await animate(httpPaths.grpc, '#e6edf3', 300);
    flash(nodeEls.inventory.g);
  } else if (kind === 'kaspi') {
    flash(nodeEls.marketplace.g);
    await animate(httpPaths.webhook, '#e6edf3', 350);
    flash(nodeEls['channel-sync'].g);
    await animate(httpPaths.syncToOrder, '#e6edf3', 600);
    flash(nodeEls.order.g);
    await animate(httpPaths.grpc, '#e6edf3', 300);
    flash(nodeEls.inventory.g);
  }
}

/* =====================================================================
   event log (Kafka events from SSE + HTTP calls made by this page)
   ===================================================================== */
const logEl = $('#log');
const logFilter = $('#log-filter');
const entries = [];
const seen = new Set();
const watchers = new Set();
let paused = false;

for (const t of TOPICS) logFilter.append(el('option', { value: t.name }, t.name));
logFilter.append(el('option', { value: 'http' }, 'HTTP-вызовы со страницы'));

function summarize(e) {
  const p = e.payload || {};
  const key = Object.keys(p).find((k) => k !== 'meta');
  const body = key && typeof p[key] === 'object' && !Array.isArray(p[key]) ? p[key] : p;
  const parts = [];
  for (const [k, v] of Object.entries(body)) {
    if (k === 'meta') continue;
    if (Array.isArray(v)) parts.push(k + '=' + v.map((x) => (x && x.sku ? `${x.sku}×${x.qty ?? 1}` : JSON.stringify(x))).join(','));
    else if (v && typeof v === 'object') continue;
    else parts.push(`${k}=${v}`);
  }
  return parts.join('  ');
}

// event-type header ("Envelope.oneof_field") -> name of the protobuf message
const EVENT_NAMES = {
  'OrderEvent.created': 'OrderCreated', 'OrderEvent.confirmed': 'OrderConfirmed', 'OrderEvent.cancelled': 'OrderCancelled',
  'PaymentCommand.request': 'RequestPayment', 'PaymentCommand.refund': 'RequestRefund',
  'PaymentEvent.succeeded': 'PaymentSucceeded', 'PaymentEvent.failed': 'PaymentFailed', 'PaymentEvent.refunded': 'PaymentRefunded',
  'InventoryEvent.reserved': 'StockReserved', 'InventoryEvent.reservation_failed': 'StockReservationFailed',
  'InventoryEvent.expired': 'ReservationExpired', 'InventoryEvent.commit_failed': 'StockCommitFailed',
};
function eventName(e) { return EVENT_NAMES[e.type] || e.type || e.topic; }
function typeOf(e) {
  const n = eventName(e);
  return e.type && e.type.includes('.') ? `${n} · ${e.type.split('.')[0]}` : n;
}

function renderEntry(x, isNew) {
  if (x.kind === 'http') {
    const color = x.status >= 500 || x.status === 0 ? 'var(--red)' : x.status >= 400 ? 'var(--amber)' : 'var(--green)';
    const row = el('div', { class: 'ev http' + (isNew ? ' new' : '') },
      el('div', { class: 'l1' },
        el('span', { class: 't' }, clock(x.time)),
        el('span', { class: 'ty' }, `${x.method} ${x.path}`),
        el('span', { class: 'meta', style: `color:${color}` }, `${x.status || 'ERR'} · ${x.ms} ms`)),
      el('div', { class: 'l2' }, `HTTP → ${x.svc}` + (x.note ? '  ' + x.note : '')),
      el('pre', { class: 'json', html: jsonHTML(x.data) }));
    row.addEventListener('click', () => row.classList.toggle('open'));
    return row;
  }
  const t = TOPIC[x.topic] || { color: '#8b98a8' };
  const row = el('div', { class: 'ev' + (isNew ? ' new' : ''), style: `border-left-color:${t.color}` },
    el('div', { class: 'l1' },
      el('span', { class: 't' }, clock(x.time)),
      el('span', { class: 'ty', style: `color:${t.color}` }, typeOf(x)),
      el('span', { class: 'meta' }, `${x.topic} p${x.partition}@${x.offset}`)),
    el('div', { class: 'l2' }, `key=${short(x.key, 13)}  ${summarize(x)}`),
    el('pre', { class: 'json', html: jsonHTML({ topic: x.topic, partition: x.partition, offset: x.offset, key: x.key, eventType: x.type, bytesOnWire: x.bytes, payload: x.payload }) }));
  row.addEventListener('click', () => row.classList.toggle('open'));
  return row;
}

function matches(x) {
  const f = logFilter.value;
  if (!f) return true;
  return f === 'http' ? x.kind === 'http' : x.topic === f;
}

function addEntry(x, live) {
  entries.push(x);
  if (entries.length > 600) entries.splice(0, entries.length - 600);
  if (!paused && matches(x)) {
    logEl.prepend(renderEntry(x, live));
    while (logEl.childElementCount > 300) logEl.lastElementChild.remove();
  }
  $('#log-count').textContent = `${entries.filter((e) => e.kind === 'kafka').length} событий Kafka`;
}

function renderLog() {
  logEl.replaceChildren(...entries.filter(matches).slice(-300).reverse().map((x) => renderEntry(x, false)));
}

logFilter.addEventListener('change', renderLog);
$('#log-pause').addEventListener('click', (ev) => {
  paused = !paused;
  ev.target.textContent = paused ? 'Продолжить' : 'Пауза';
  if (!paused) renderLog();
});
$('#log-clear').addEventListener('click', () => { entries.length = 0; renderLog(); });

function onKafka(e, live) {
  const k = `${e.topic}:${e.partition}:${e.offset}`;
  if (seen.has(k)) return;
  seen.add(k);
  const x = Object.assign({ kind: 'kafka' }, e);
  const t = TOPIC[e.topic];
  if (t) {
    t.count++;
    topicEls[t.name].cnt.textContent = t.count;
    const nm = eventName(e);
    topicEls[t.name].last.textContent = nm.length > 20 ? nm.slice(0, 19) + '…' : nm;
  }
  addEntry(x, live);
  if (live) {
    animateEvent(e);
    for (const w of watchers) w(x);
  }
}

function connectEvents() {
  const es = new EventSource('/api/events');
  es.addEventListener('history', (m) => {
    for (const e of JSON.parse(m.data) || []) onKafka(e, false);
  });
  es.addEventListener('event', (m) => onKafka(JSON.parse(m.data), true));
}

/* =====================================================================
   HTTP through the console proxy
   ===================================================================== */
async function api(method, url, opts = {}) {
  const { body, headers = {}, quiet = false, note } = opts;
  const t0 = performance.now();
  let status = 0, text = '', hdrs = new Headers();
  try {
    const init = { method, headers: Object.assign({}, headers) };
    if (body !== undefined) {
      init.headers['Content-Type'] = 'application/json';
      init.body = typeof body === 'string' ? body : JSON.stringify(body);
    }
    const r = await fetch(url, init);
    status = r.status;
    hdrs = r.headers;
    text = await r.text();
  } catch (err) {
    text = JSON.stringify({ error: String(err) });
  }
  const ms = Math.round(performance.now() - t0);
  let data = null;
  try { data = text ? JSON.parse(text) : null; } catch { data = text; }
  const m = url.match(/^\/svc\/([^/]+)(\/[^?]*)?/);
  const res = { status, ms, headers: hdrs, data, text, url, method, ok: status >= 200 && status < 300 };
  if (!quiet) {
    addEntry({ kind: 'http', time: new Date(), method, path: m ? (m[2] || '/') + (url.includes('?') ? '?' + url.split('?')[1] : '') : url,
      svc: m ? m[1] : 'console', status, ms, data, note }, true);
  }
  return res;
}

/* =====================================================================
   health of services, Kafka brokers, leader
   ===================================================================== */
const health = {};
async function pollHealth() {
  const r = await api('GET', '/api/health', { quiet: true });
  const box = $('#health');
  box.replaceChildren(...SERVICES.map((s) => {
    const h = r.data && r.data[s.id];
    health[s.id] = !!(h && h.up);
    return el('span', { class: 'pill', title: h ? `${h.ms} ms` : 'нет ответа' }, el('span', { class: 'dot ' + (h ? (h.up ? 'up' : 'down') : '') }), s.label);
  }));
  for (const [id, n] of Object.entries(NODES)) {
    if (!n.svc) continue;
    const up = n.svc.every((s) => health[s]);
    nodeEls[id].g.classList.toggle('up', up);
    nodeEls[id].g.classList.toggle('down', !up);
  }
}

let kafkaState = null;
async function pollKafka() {
  const r = await api('GET', '/api/kafka', { quiet: true });
  if (!r.ok) return;
  kafkaState = r.data;
  const parts = Object.values(r.data.topics || {}).flat();
  (r.data.brokers || []).forEach((b, i) => {
    if (!brokerEls[i]) return;
    const led = parts.filter((p) => p.leader === b.id).length;
    brokerEls[i].g.classList.toggle('up', b.up);
    brokerEls[i].g.classList.toggle('down', !b.up);
    brokerEls[i].sub.textContent = b.up ? `id ${b.id} · лидер ${led} партиций` : 'остановлен';
  });
  if (activeTab === 'cluster') renderKafka();
}

let leaderState = [];
async function pollLeader() {
  const rs = await Promise.all(['inventory-1', 'inventory-2'].map((s) => api('GET', `/svc/${s}/admin/leader`, { quiet: true })));
  leaderState = rs.map((r, i) => ({ svc: i ? 'inventory-2' : 'inventory-1', ok: r.ok, data: r.data }));
  const cur = leaderState.find((x) => x.ok && x.data.election && x.data.election.currentLeader);
  nodeEls.inventory.sub.textContent = cur ? `лидер: ${cur.data.election.currentLeader}` : 'PG 2 шарда';
  if (activeTab === 'cluster') renderLeader();
}

/* =====================================================================
   scenarios and the saga tracker
   ===================================================================== */
const scSku = $('#sc-sku');
let lastOrder = { id: '', lsn: '' };

async function loadProducts() {
  const r = await api('GET', '/svc/inventory-1/products?limit=200', { quiet: true });
  const items = (r.data && r.data.items) || [];
  const cur = scSku.value;
  scSku.replaceChildren(...items.map((p) => el('option', { value: p.sku },
    `${p.sku} · ${p.stock ? p.stock.available : '?'} шт · ${(p.priceKzt || 0).toLocaleString('ru-RU')} ₸`)));
  if (cur) scSku.value = cur;
  if (!items.length) scSku.append(el('option', { value: 'IPHONE-15' }, 'IPHONE-15 (запустите seed.ps1)'));
}

function note(html) { $('#sc-note').innerHTML = html; }

async function stockOf(sku) {
  const [inv, cat, kaspi] = await Promise.all([
    api('GET', `/svc/inventory-1/products/${encodeURIComponent(sku)}`, { quiet: true }),
    api('GET', `/svc/catalog/catalog/products/${encodeURIComponent(sku)}`, { quiet: true }),
    api('GET', '/svc/marketplace/channels/kaspi/offers', { quiet: true }),
  ]);
  const s = inv.ok && inv.data.stock ? inv.data.stock : null;
  const c = cat.ok && cat.data.stock ? cat.data.stock : null;
  const k = kaspi.ok && kaspi.data.offers ? kaspi.data.offers[sku] : null;
  return {
    inv: s ? { available: s.available, reserved: s.reserved, sold: s.sold, version: s.version, shard: inv.data.shard } : null,
    cat: c ? { available: c.available, version: c.version } : null,
    kaspi: k ? { available: k.available, version: k.version } : null,
  };
}

const SAGA = ['PENDING', 'STOCK_RESERVED', 'CONFIRMED'];
const tracker = { id: null, gen: 0 };

async function track(orderId, sku, before, title) {
  const gen = ++tracker.gen;
  tracker.id = orderId;
  const box = $('#tracker');
  const related = [];
  const watcher = (x) => { if (x.key === orderId) { related.push(x); draw(); } };
  watchers.add(watcher);
  let order = null, hist = [], after = null;

  function draw() {
    if (gen !== tracker.gen) return;
    const st = order ? order.status : 'PENDING';
    const failed = st === 'CANCELLED';
    const reached = failed ? hist.map((h) => h.to) : SAGA.slice(0, SAGA.indexOf(st) + 1);
    const steps = [];
    SAGA.forEach((s, i) => {
      if (failed && s === 'CONFIRMED') return;
      if (i) steps.push(el('span', { class: 'arrow' }, '→'));
      const done = reached.includes(s) || (s === 'PENDING');
      steps.push(el('span', { class: 'step ' + (s === st ? 'current' : done ? 'done' : '') }, s));
    });
    if (failed) {
      steps.push(el('span', { class: 'arrow' }, '→'));
      steps.push(el('span', { class: 'step fail' }, `CANCELLED${order.cancelReason ? ' · ' + order.cancelReason : ''}${order.refundStatus ? ' · refund ' + order.refundStatus : ''}`));
    }
    const created = order ? new Date(order.createdAt).getTime() : 0;
    const histTable = el('table', {},
      el('tr', {}, el('th', {}, 'переход'), el('th', {}, 'причина (событие)'), el('th', { class: 'num' }, 'с момента создания')),
      hist.map((h) => el('tr', {},
        el('td', { class: 'mono' }, `${h.from || '∅'} → ${h.to}`),
        el('td', {}, h.cause),
        el('td', { class: 'num mono' }, created ? `+${Math.max(0, new Date(h.at).getTime() - created)} ms` : ''))));
    const chips = related.map((x) => el('span', { class: 'chip', style: `border-color:${(TOPIC[x.topic] || {}).color};color:${(TOPIC[x.topic] || {}).color}` }, typeOf(x).split(' · ')[0]));
    const stockRow = (label, s) => el('tr', {}, el('td', {}, label),
      ...['available', 'reserved', 'sold', 'version'].map((k) => el('td', { class: 'num mono' }, s && s[k] !== undefined ? s[k] : '·')));
    const stockTable = el('table', {},
      el('tr', {}, el('th', {}, sku), el('th', { class: 'num' }, 'available'), el('th', { class: 'num' }, 'reserved'), el('th', { class: 'num' }, 'sold'), el('th', { class: 'num' }, 'version')),
      stockRow('inventory до', before && before.inv),
      stockRow('inventory после', after && after.inv),
      stockRow('catalog (MongoDB)', after && after.cat),
      stockRow('Kaspi (маркетплейс)', after && after.kaspi));
    box.replaceChildren(...[
      el('h2', {}, title || 'Сага заказа', el('span', { class: 'right hint mono' }, orderId)),
      el('div', { class: 'saga' }, steps),
      related.length ? el('div', { class: 'section' }, el('h3', {}, 'События Kafka с key = orderId'), el('div', {}, chips)) : null,
      hist.length ? el('div', { class: 'section' }, el('h3', {}, 'order_history'), histTable) : null,
      el('div', { class: 'section' }, el('h3', {}, 'Остаток: источник правды и его копии (eventual consistency)'), stockTable),
    ].filter(Boolean));
  }

  draw();
  const t0 = Date.now();
  while (gen === tracker.gen && Date.now() - t0 < 60000) {
    const [o, h] = await Promise.all([
      api('GET', `/svc/order/orders/${orderId}?consistency=strong`, { quiet: true }),
      api('GET', `/svc/order/orders/${orderId}/history`, { quiet: true }),
    ]);
    if (o.ok) order = o.data.order;
    if (h.ok) hist = h.data.history || [];
    draw();
    if (order && (order.status === 'CONFIRMED' || order.status === 'CANCELLED')) break;
    await sleep(350);
  }
  for (let i = 0; i < 6 && gen === tracker.gen; i++) {
    after = await stockOf(sku);
    draw();
    await sleep(700);
  }
  watchers.delete(watcher);
  loadProducts();
}

function orderBody() {
  return {
    channel: $('#sc-channel').value,
    customer: $('#sc-customer').value || 'aidar',
    items: [{ sku: scSku.value, qty: Math.max(1, +$('#sc-qty').value || 1) }],
  };
}

async function placeOrder(title) {
  const body = orderBody();
  const sku = body.items[0].sku;
  const before = await stockOf(sku);
  animateHttp('order');
  const r = await api('POST', '/svc/order/orders', { body, headers: { 'Idempotency-Key': 'web-' + rid() } });
  if (r.status === 201) {
    lastOrder = { id: r.data.order.id, lsn: r.data.writeLsn };
    note(`Заказ <b class="mono">${short(lastOrder.id)}</b> создан со статусом PENDING за ${r.ms} ms. Дальше его ведёт сага через Kafka, смотрите схему.`);
    await track(lastOrder.id, sku, before, title);
  } else {
    note(`Ответ ${r.status}: <span class="mono">${esc((r.data && r.data.error) || r.text)}</span>`);
  }
  return r;
}

function busy(btn, fn) {
  return async () => {
    btn.disabled = true;
    try { await fn(); } catch (err) { note(esc(String(err))); } finally { btn.disabled = false; }
  };
}

function bindScenarios() {
  const b = (id, fn) => { const btn = $(id); btn.addEventListener('click', busy(btn, fn)); };

  b('#sc-order', () => placeOrder('Сага заказа'));

  b('#sc-payfail', async () => {
    const prev = await api('GET', '/svc/payment/admin/chaos', { quiet: true });
    await api('POST', '/svc/payment/admin/chaos', { body: { failRate: 1, delayMs: 0 }, note: 'все платежи будут отклонены' });
    try {
      await placeOrder('Компенсация: платёж отклонён');
    } finally {
      await api('POST', '/svc/payment/admin/chaos', { body: prev.ok ? prev.data : { failRate: 0, delayMs: 0 }, note: 'настройки платежей восстановлены' });
    }
    note('Платёж отклонён, сага выполнила компенсацию: OrderCancelled, inventory снял бронь, reserved вернулся к прежнему значению.');
  });

  b('#sc-kaspi', async () => {
    const sku = scSku.value;
    const before = await stockOf(sku);
    animateHttp('kaspi');
    const r = await api('POST', '/svc/marketplace/simulate/kaspi-order', {
      body: { customer: 'kaspi-' + rid().slice(0, 4), items: [{ sku, qty: 1 }], duplicates: 5 },
    });
    if (!r.ok) { note(`Ответ ${r.status}`); return; }
    const ids = [...new Set((r.data.responses || []).map((x) => x.orderId).filter(Boolean))];
    const replayed = (r.data.responses || []).filter((x) => x.replayed).length;
    note(`Kaspi прислал один заказ ${r.data.webhooksSent} раз: создан <b>${ids.length}</b> заказ, ${replayed} ответов помечены Idempotent-Replayed. Ключ: <span class="mono">kaspi-${esc(r.data.orderCode)}</span>.`);
    if (ids[0]) { lastOrder = { id: ids[0], lsn: '' }; await track(ids[0], sku, before, 'Kaspi: 5 дублей вебхука, 1 заказ'); }
  });

  b('#sc-flash', async () => {
    const sku = scSku.value;
    const before = await stockOf(sku);
    note(`Отправляю 30 заказов на ${esc(sku)} одновременно...`);
    // every buyer is a different customer with their own wallet
    const res = await Promise.all(Array.from({ length: 30 }, (_, i) =>
      api('POST', '/svc/order/orders', {
        body: { channel: 'SITE', customer: `buyer-${rid().slice(0, 5)}-${i}`, items: [{ sku, qty: 1 }] },
        headers: { 'Idempotency-Key': 'flash-' + rid() }, quiet: true,
      })));
    const ids = res.filter((r) => r.status === 201).map((r) => r.data.order.id);
    const rejected = res.filter((r) => r.status === 409).length;
    note(`API приняло ${ids.length}, отклонило сразу ${rejected} (409). Жду окончания саг...`);
    let st = {}, reasons = {};
    for (let i = 0; i < 30; i++) {
      await sleep(700);
      const os = await Promise.all(ids.map((id) => api('GET', `/svc/order/orders/${id}?consistency=strong`, { quiet: true })));
      st = {};
      reasons = {};
      for (const o of os) {
        if (!o.ok) continue;
        const ord = o.data.order;
        st[ord.status] = (st[ord.status] || 0) + 1;
        if (ord.cancelReason) reasons[ord.cancelReason] = (reasons[ord.cancelReason] || 0) + 1;
      }
      if (!st.PENDING && !st.STOCK_RESERVED) break;
    }
    const after = await stockOf(sku);
    const audit = await api('GET', `/svc/inventory-1/pos/audit/${encodeURIComponent(sku)}`, { quiet: true });
    tracker.gen++;
    const ok = audit.ok && audit.data.invariantsOk;
    const row = (k, v) => el('tr', {}, el('td', {}, k), el('td', { class: 'num mono' }, v));
    put($('#tracker'),
      el('h2', {}, `Распродажа: 30 покупателей на ${sku}`),
      el('table', {},
        row('было в наличии', before.inv ? before.inv.available : '?'),
        row('запросов отправлено', 30),
        row('принято API (201)', ids.length),
        row('отклонено сразу (409, предпроверка по gRPC)', rejected),
        row('подтверждено (CONFIRMED)', st.CONFIRMED || 0),
        row('отменено сагой (CANCELLED)', st.CANCELLED || 0),
        ...Object.entries(reasons).map(([r, n]) => row('  причина: ' + r, n)),
        row('осталось в наличии', after.inv ? after.inv.available : '?'),
        row('инварианты остатка', ok ? 'ok' : 'НАРУШЕНЫ')),
      el('div', { class: 'hint', style: 'margin-top:8px' },
        'Предпроверка в order оптимистичная и может пропустить лишние заказы. Решает атомарный UPDATE ... WHERE available >= qty в inventory: подтверждённых никогда не больше, чем было на складе, остальные заказы сага отменяет с OUT_OF_STOCK.'));
    note(`Распродажа завершена: подтверждено ${st.CONFIRMED || 0} из ${ids.length} принятых, перепродажи нет.`);
    loadProducts();
  });

  b('#sc-restock', async () => {
    const r = await api('POST', `/svc/inventory-1/products/${encodeURIComponent(scSku.value)}/restock`, { body: { qty: 10 } });
    note(r.ok ? 'Склад пополнен. StockChanged ушёл в Kafka: catalog и Kaspi обновятся через несколько миллисекунд.' : `Ответ ${r.status}`);
    loadProducts();
  });

  const outBtn = $('#sc-outage');
  outBtn.addEventListener('click', busy(outBtn, async () => {
    const cur = await api('GET', '/svc/marketplace/channels/kaspi/offers', { quiet: true });
    const down = !(cur.ok && cur.data.down);
    await api('POST', '/svc/marketplace/admin/outage', { body: { channel: 'kaspi', down } });
    outBtn.textContent = down ? 'Kaspi: выключить сбой' : 'Kaspi: включить сбой';
    note(down
      ? 'Kaspi отвечает 503. Пополните склад или сделайте заказы: channel-sync повторит каждое обновление 3 раза с backoff и jitter, затем отправит его в stock.sync.dlq. После 5 недоставленных обновлений подряд breaker перейдёт в OPEN и следующие сразу пойдут в DLQ.'
      : 'Kaspi снова доступен. Breaker перейдёт в HALF_OPEN, затем CLOSED. Нажмите «Переотправить DLQ», чтобы доставить пропущенное.');
  }));

  b('#sc-dlq', async () => {
    const r = await api('POST', '/svc/channel-sync/admin/dlq/replay');
    if (r.ok) note(`DLQ: прочитано ${r.data.read}, доставлено ${r.data.delivered}, снова в DLQ ${r.data.deadAgain}.`);
  });
}

/* =====================================================================
   API explorer (OpenAPI 3)
   ===================================================================== */
let spec = null;
const ops = [];

async function loadSpec() {
  const r = await api('GET', '/openapi.json', { quiet: true });
  spec = r.data;
  for (const [path, item] of Object.entries(spec.paths)) {
    for (const [method, op] of Object.entries(item)) {
      if (method === 'servers' || method === 'parameters') continue;
      ops.push({ path, method, op, servers: item.servers || spec.servers });
    }
  }
  renderOpList();
  const first = ops.find((o) => o.path === '/orders' && o.method === 'post');
  if (first) showOp(first);
}

function renderOpList() {
  const q = $('#api-filter').value.trim().toLowerCase();
  const list = $('#api-list');
  list.replaceChildren();
  for (const tag of spec.tags) {
    const mine = ops.filter((o) => o.op.tags[0] === tag.name &&
      (!q || (o.path + ' ' + o.op.summary + ' ' + o.method + ' ' + tag.name).toLowerCase().includes(q)));
    if (!mine.length) continue;
    list.append(el('div', { class: 'tag-title', title: tag.description }, tag.name));
    for (const o of mine) {
      const item = el('div', { class: 'op-item', title: o.op.summary, onclick: () => showOp(o) },
        el('span', { class: 'm ' + o.method }, o.method.toUpperCase()),
        el('span', { class: 'path' }, o.path));
      o.itemEl = item;
      list.append(item);
    }
  }
}
$('#api-filter').addEventListener('input', renderOpList);

function deref(s) {
  if (s && s.$ref) return spec.components.schemas[s.$ref.split('/').pop()];
  return s;
}

function schemaView(s, depth = 0) {
  s = deref(s);
  if (!s) return el('span', {});
  if (s.type === 'array') return el('span', {}, el('span', { class: 'type' }, 'array of '), schemaView(s.items, depth));
  if (s.type !== 'object' || !s.properties) {
    return el('span', {}, el('span', { class: 'type' }, s.type || 'any'), s.enum ? el('span', { class: 'enum' }, ' ' + s.enum.join(' | ')) : null);
  }
  const req = new Set(s.required || []);
  return el('div', { style: depth ? 'margin-left:16px' : '' }, Object.entries(s.properties).map(([k, v]) => {
    const d = deref(v);
    const nested = d && (d.type === 'object' && d.properties) && depth < 2;
    return el('div', { class: 'prop' }, `${k}${req.has(k) ? '*' : ''}: `,
      nested ? el('span', {}, '{', schemaView(d, depth + 1), '}') : schemaView(v, depth + 1));
  }));
}

function directFor(o, proxy) {
  const proxies = o.servers.filter((s) => !s.url.startsWith('http'));
  const directs = o.servers.filter((s) => s.url.startsWith('http'));
  const i = proxies.findIndex((s) => s.url === proxy);
  return (directs[i] || directs[0] || { url: location.origin }).url;
}

function showOp(o) {
  for (const x of ops) if (x.itemEl) x.itemEl.classList.toggle('active', x === o);
  const box = $('#api-op');
  const op = o.op;
  const params = op.parameters || [];
  const inputs = {};
  const proxies = o.servers.filter((s) => !s.url.startsWith('http'));
  const serverSel = el('select', {}, proxies.map((s) => el('option', { value: s.url }, `${s.description}${s.url ? ' (' + s.url + ')' : ''}`)));

  const paramRows = params.map((p) => {
    let input;
    let val = p.example !== undefined ? String(p.example) : '';
    if (p.name === 'id' || p.name === 'orderId') val = lastOrder.id || val;
    if (p.name === 'minLsn') val = lastOrder.lsn || '';
    if (p.name === 'Idempotency-Key') val = 'web-' + rid();
    if (p.schema && p.schema.enum) {
      input = el('select', {}, p.required ? null : el('option', { value: '' }, ''), p.schema.enum.map((v) => el('option', { value: v, selected: String(v) === val }, v)));
    } else {
      input = el('input', { type: 'text', value: val, placeholder: p.schema && p.schema.type === 'integer' ? 'число' : '' });
    }
    inputs[p.in + ':' + p.name] = { p, input };
    return [
      el('div', { class: 'pname' }, p.name, p.required ? el('span', { class: 'req' }, '*') : null, el('small', {}, p.in)),
      input,
      p.description ? el('div', { class: 'pdesc' }, p.description) : null,
    ];
  });

  let bodyArea = null;
  if (op.requestBody) {
    const c = op.requestBody.content['application/json'];
    bodyArea = el('textarea', { class: 'body', spellcheck: 'false' });
    bodyArea.value = JSON.stringify(c.example || {}, null, 2);
  }

  const out = el('div', { class: 'section' });
  const curlPre = el('pre', { class: 'json curl' });
  const isSSE = o.path === '/api/events';
  const sendBtn = el('button', { class: 'btn primary', disabled: isSSE }, isSSE ? 'Поток открыт на вкладке «Поток»' : 'Отправить');

  function build() {
    let path = o.path;
    const q = new URLSearchParams();
    const headers = {};
    for (const { p, input } of Object.values(inputs)) {
      const v = input.value.trim();
      if (p.in === 'path') path = path.replace(`{${p.name}}`, encodeURIComponent(v));
      else if (v === '') continue;
      else if (p.in === 'query') q.set(p.name, v);
      else if (p.in === 'header') headers[p.name] = v;
    }
    const qs = q.toString() ? '?' + q.toString() : '';
    return { url: serverSel.value + path + qs, direct: directFor(o, serverSel.value) + path + qs, headers };
  }

  function updateCurl() {
    const { direct, headers } = build();
    let s = `curl -i -X ${o.method.toUpperCase()} "${direct}"`;
    for (const [k, v] of Object.entries(headers)) s += ` \\\n  -H "${k}: ${v}"`;
    if (bodyArea) {
      let b = bodyArea.value;
      try { b = JSON.stringify(JSON.parse(b)); } catch { /* keep as typed */ }
      s += ` \\\n  -H "Content-Type: application/json" \\\n  -d '${b}'`;
    }
    curlPre.textContent = s;
  }

  sendBtn.addEventListener('click', async () => {
    const { url, headers } = build();
    let body;
    if (bodyArea) {
      try { body = JSON.stringify(JSON.parse(bodyArea.value)); } catch (err) {
        out.replaceChildren(el('div', { class: 'badge bad' }, 'Тело запроса не является валидным JSON: ' + err.message));
        return;
      }
    }
    sendBtn.disabled = true;
    const sentAt = Date.now() - 50;
    const after = [];
    const evBox = el('div', { class: 'after-events' });
    const watcher = (x) => {
      if (new Date(x.time).getTime() < sentAt) return;
      after.push(x);
      evBox.prepend(renderEntry(x, true));
    };
    watchers.add(watcher);
    if (o.path === '/orders' && o.method === 'post') animateHttp('order');
    const r = await api(o.method.toUpperCase(), url, { body, headers });
    sendBtn.disabled = false;
    if (o.path === '/orders' && r.status === 201) lastOrder = { id: r.data.order.id, lsn: r.data.writeLsn };
    if (o.path === '/orders' && r.status === 200 && r.data && r.data.id) lastOrder = { id: r.data.id, lsn: '' };
    const interesting = ['x-write-lsn', 'x-served-by', 'idempotent-replayed', 'location', 'content-type'];
    const hdrs = interesting.filter((h) => r.headers.get(h)).map((h) => el('div', {}, el('b', {}, h), ': ', r.headers.get(h)));
    const cls = 's' + String(r.status)[0];
    const evHead = el('h3', {}, 'События Kafka после этого запроса (5 c)');
    put(out,
      el('h3', {}, 'Ответ'),
      el('div', { class: 'resp-meta' }, el('span', { class: 'status ' + cls }, r.status || 'ERR'), el('span', { class: 'muted' }, `${r.ms} ms`)),
      hdrs.length ? el('div', { class: 'hdrs' }, hdrs) : null,
      el('pre', { class: 'json', html: jsonHTML(r.data) }),
      el('div', { class: 'section' }, evHead, evBox));
    setTimeout(() => {
      watchers.delete(watcher);
      evHead.textContent = after.length
        ? `События Kafka после этого запроса: ${after.length}`
        : 'Событий Kafka после этого запроса не было (чтение или синхронная операция)';
    }, 5000);
  });

  const respCodes = Object.entries(op.responses || {}).map(([code, r]) => [el('code', {}, code), el('span', {}, r.description)]);
  const reqSchema = op.requestBody && op.requestBody.content['application/json'].schema;

  put(box,
    el('div', { class: 'op-head' }, el('span', { class: 'm ' + o.method }, o.method.toUpperCase()), el('span', { class: 'path' }, o.path),
      el('span', { class: 'badge' }, op.tags[0])),
    el('div', { class: 'op-summary' }, op.summary),
    el('div', { class: 'op-desc' }, op.description),
    op['x-flow'] ? el('div', { class: 'section' }, el('h3', {}, 'Что происходит внутри'), el('ol', { class: 'flow' }, op['x-flow'].map((s) => el('li', {}, s)))) : null,
    op['x-events'] ? el('div', { class: 'section' }, el('h3', {}, 'Публикует в Kafka'), op['x-events'].map((s) => el('span', { class: 'chip' }, s))) : null,
    el('div', { class: 'section' }, el('h3', {}, 'Запрос'),
      el('div', { class: 'params' },
        el('div', { class: 'pname' }, 'сервер'), serverSel,
        paramRows.flat()),
      bodyArea ? el('div', { class: 'section' }, el('h3', {}, 'Тело (application/json)'), bodyArea,
        reqSchema ? el('div', { class: 'schema', style: 'margin-top:8px' }, schemaView(reqSchema)) : null) : null,
      el('div', { class: 'row', style: 'margin-top:12px' }, sendBtn)),
    out,
    el('div', { class: 'section' }, el('h3', {}, 'Коды ответа'), el('div', { class: 'codes' }, respCodes.flat())),
    el('div', { class: 'section' }, el('h3', {}, 'curl (напрямую в сервис)'), curlPre));

  box.oninput = updateCurl;
  box.onchange = updateCurl;
  updateCurl();
}

/* =====================================================================
   cluster tab
   ===================================================================== */
function card(id, title, ...content) {
  put($(id), el('h2', {}, title), content);
}

function renderKafka() {
  const k = kafkaState;
  if (!k) return;
  const brokers = el('div', { class: 'brokers' }, (k.brokers || []).map((b) =>
    el('div', { class: 'broker ' + (b.up ? 'up' : 'down') }, el('b', {}, b.addr.split(':')[0]), b.up ? `id ${b.id}` : 'остановлен')));
  const rows = Object.keys(k.topics || {}).sort().map((t) => el('tr', {},
    el('td', { class: 'mono', style: `color:${(TOPIC[t] || {}).color}` }, t),
    el('td', {}, el('div', { class: 'parts' }, k.topics[t].map((p) => {
      const offline = p.leader < 0;
      const shrunk = (p.isr || []).length < (p.replicas || []).length;
      return el('span', { class: 'part' + (offline ? ' offline' : shrunk ? ' shrunk' : ''),
        title: `partition ${p.id}: leader ${p.leader}, replicas [${p.replicas}], ISR [${p.isr}]` }, `p${p.id} L${p.leader} ·${(p.isr || []).length}`);
    })))));
  card('#cl-kafka', 'Kafka', brokers,
    el('table', {}, el('tr', {}, el('th', {}, 'топик'), el('th', {}, 'партиции: лидер · размер ISR')), rows),
    el('div', { class: 'hint', style: 'margin-top:8px' }, 'Остановите брокер (docker stop kafka-2): лидеры его партиций переедут, ISR станет 2 (жёлтый). acks=all и min.insync=2 позволяют писать дальше. При двух остановленных брокерах запись невозможна, события ждут в outbox.'),
    k.error ? el('div', { class: 'badge bad' }, k.error) : null);
}

function renderLeader() {
  const rows = leaderState.map((x) => {
    const e = x.ok && x.data.election;
    return el('tr', {}, el('td', { class: 'mono' }, x.svc),
      el('td', {}, x.ok ? (e.isLeader ? el('span', { class: 'badge ok' }, 'ЛИДЕР') : el('span', { class: 'badge' }, 'follower')) : el('span', { class: 'badge bad' }, 'нет ответа')),
      el('td', { class: 'num mono' }, e && e.isLeader ? e.fencingToken : ''));
  });
  const any = leaderState.find((x) => x.ok);
  const fence = any ? (any.data.fence || []).map((f) => el('tr', {}, el('td', {}, `shard-${f.shard}`), el('td', { class: 'num mono' }, f.token), el('td', { class: 'mono' }, f.holder))) : [];
  const leader = leaderState.find((x) => x.ok && x.data.election.isLeader);
  const stallBtn = el('button', { class: 'btn warn', disabled: !leader }, 'Заморозить лидера на 12 c');
  stallBtn.addEventListener('click', busy(stallBtn, async () => {
    await api('POST', `/svc/${leader.svc}/admin/expirer/stall?seconds=12`);
  }));
  card('#cl-leader', 'Лидер inventory (etcd)',
    el('table', {}, el('tr', {}, el('th', {}, 'экземпляр'), el('th', {}, 'роль'), el('th', { class: 'num' }, 'fencing token')), rows),
    el('div', { class: 'section' }, el('h3', {}, 'leader_fence в шардах'),
      el('table', {}, el('tr', {}, el('th', {}, 'шард'), el('th', { class: 'num' }, 'token'), el('th', {}, 'кто писал')), fence)),
    el('div', { class: 'row', style: 'margin-top:10px' }, stallBtn),
    el('div', { class: 'hint', style: 'margin-top:6px' }, 'Замороженный лидер теряет lease, etcd выбирает другой экземпляр с большим токеном. Проснувшись, старый пытается записать с прежним токеном и получает отказ базы ([FENCED] в логах).'));
}

async function renderCluster() {
  const [pg, mongo, breakers, kaspi, site, chaos, audit, inv, cat, shards, stats] = await Promise.all([
    api('GET', '/svc/order/admin/replication', { quiet: true }),
    api('GET', '/svc/catalog/admin/replicaset', { quiet: true }),
    api('GET', '/svc/channel-sync/admin/breakers', { quiet: true }),
    api('GET', '/svc/marketplace/channels/kaspi/offers', { quiet: true }),
    api('GET', '/svc/marketplace/channels/site/offers', { quiet: true }),
    api('GET', '/svc/payment/admin/chaos', { quiet: true }),
    api('GET', '/svc/payment/ledger/audit', { quiet: true }),
    api('GET', '/svc/inventory-1/products?limit=200', { quiet: true }),
    api('GET', '/svc/catalog/catalog/products?limit=200', { quiet: true }),
    api('GET', '/svc/inventory-1/admin/shards', { quiet: true }),
    api('GET', '/svc/order/orders/stats', { quiet: true }),
  ]);
  if (activeTab !== 'cluster') return;

  // PostgreSQL
  if (pg.ok) {
    const reps = (pg.data.primary && pg.data.primary.replicas) || [];
    const r = pg.data.replica || {};
    card('#cl-pg', 'PostgreSQL репликация (orders)',
      el('div', { class: 'kv' },
        el('div', {}, 'primary LSN'), el('div', { class: 'mono' }, pg.data.primaryLsn),
        el('div', {}, 'режим'), el('div', {}, pg.data.synchronousStandbyNames ? el('span', { class: 'badge warn' }, 'синхронный: ' + pg.data.synchronousStandbyNames) : el('span', { class: 'badge ok' }, 'асинхронный')),
        el('div', {}, 'реплика применила'), el('div', { class: 'mono' }, r.replayLsn || pg.data.replicaError || '·'),
        el('div', {}, 'задержка применения'), el('div', { class: 'mono' }, r.recoveryMinApplyDelay || '·')),
      el('table', { style: 'margin-top:10px' }, el('tr', {}, el('th', {}, 'standby'), el('th', {}, 'state'), el('th', {}, 'sync'), el('th', { class: 'num' }, 'lag, байт'), el('th', { class: 'num' }, 'lag, ms')),
        reps.map((x) => el('tr', {}, el('td', { class: 'mono' }, x.application), el('td', {}, x.state), el('td', {}, x.syncState),
          el('td', { class: 'num mono' }, x.lagBytes), el('td', { class: 'num mono' }, Math.round(x.replayLagMs))))),
      reps.length ? null : el('div', { class: 'badge bad', style: 'margin-top:8px' }, 'реплика не подключена'));
  } else card('#cl-pg', 'PostgreSQL репликация (orders)', el('div', { class: 'badge bad' }, 'order-service не отвечает'));

  // MongoDB
  if (mongo.ok) {
    card('#cl-mongo', 'MongoDB replica set',
      el('div', { class: 'kv' }, el('div', {}, 'set / term'), el('div', { class: 'mono' }, `${mongo.data.set} / ${mongo.data.electionTerm}`),
        el('div', {}, 'чтение / запись'), el('div', { class: 'mono' }, `${mongo.data.readPreference} / w:${mongo.data.writeConcern}`)),
      el('table', { style: 'margin-top:10px' }, el('tr', {}, el('th', {}, 'узел'), el('th', {}, 'роль'), el('th', { class: 'num' }, 'отставание, c')),
        (mongo.data.members || []).map((m) => el('tr', {}, el('td', { class: 'mono' }, m.name),
          el('td', {}, el('span', { class: 'badge ' + (m.state === 'PRIMARY' ? 'ok' : m.healthy ? '' : 'bad') }, m.state)),
          el('td', { class: 'num mono' }, m.lagSeconds !== undefined ? m.lagSeconds : '')))),
      el('div', { class: 'hint', style: 'margin-top:8px' }, 'docker kill primary: оставшиеся узлы выберут новый primary примерно за 10 c, term вырастет.'));
  } else card('#cl-mongo', 'MongoDB replica set', el('div', { class: 'badge bad' }, 'catalog-service не отвечает'));

  // channels
  const bState = breakers.ok ? breakers.data : {};
  const chRow = (ch, offers) => el('tr', {}, el('td', { class: 'mono' }, ch),
    el('td', {}, el('span', { class: 'badge ' + (bState[ch] === 'OPEN' ? 'bad' : bState[ch] === 'HALF_OPEN' ? 'warn' : 'ok') }, bState[ch] || '·')),
    el('td', {}, offers.ok && offers.data.down ? el('span', { class: 'badge bad' }, '503') : el('span', { class: 'badge ok' }, 'доступен')),
    el('td', { class: 'num mono' }, offers.ok ? Object.keys(offers.data.offers || {}).length : ''),
    el('td', { class: 'num mono' }, offers.ok ? offers.data.staleUpdatesIgnored : ''));
  card('#cl-sync', 'Каналы продаж',
    el('table', {}, el('tr', {}, el('th', {}, 'канал'), el('th', {}, 'circuit breaker'), el('th', {}, 'API'), el('th', { class: 'num' }, 'офферов'), el('th', { class: 'num' }, 'старых версий отброшено')),
      chRow('kaspi', kaspi), chRow('site', site)),
    el('div', { class: 'hint', style: 'margin-top:8px' }, 'Сбой Kaspi включается кнопкой на вкладке «Поток». Маркетплейс принимает обновление, только если его version больше сохранённой.'));

  // payments
  const c = chaos.ok ? chaos.data : { failRate: 0, delayMs: 0 };
  const fr = el('input', { type: 'number', min: 0, max: 1, step: 0.1, value: c.failRate, style: 'width:80px' });
  const dl = el('input', { type: 'number', min: 0, step: 100, value: c.delayMs, style: 'width:90px' });
  const save = el('button', { class: 'btn' }, 'Применить');
  save.addEventListener('click', busy(save, () => api('POST', '/svc/payment/admin/chaos', { body: { failRate: +fr.value, delayMs: +dl.value } })));
  const a = audit.ok ? audit.data : {};
  card('#cl-pay', 'Платежи',
    el('div', { class: 'row' }, el('label', { class: 'field' }, 'вероятность отказа', fr), el('label', { class: 'field' }, 'задержка, ms', dl), save),
    el('div', { class: 'kv', style: 'margin-top:10px' },
      el('div', {}, 'сумма всех проводок'), el('div', { class: 'mono' }, a.sumOfAllEntries ?? '·'),
      el('div', {}, 'несбалансированных tx'), el('div', { class: 'mono' }, a.unbalancedTransactions ?? '·'),
      el('div', {}, 'повторов SERIALIZABLE'), el('div', { class: 'mono' }, a.serializationRetries ?? '·'),
      el('div', {}, 'инварианты'), el('div', {}, a.invariantsOk ? el('span', { class: 'badge ok' }, 'ok') : el('span', { class: 'badge bad' }, 'нарушены'))));

  // stock: source of truth vs projections
  const catMap = {};
  for (const d of (cat.ok && cat.data.items) || []) catMap[d._id || d.sku] = d.stock || {};
  const kOffers = (kaspi.ok && kaspi.data.offers) || {};
  const items = (inv.ok && inv.data.items) || [];
  const prev = renderCluster.prev || {};
  const next = {};
  const rows = items.map((p) => {
    const s = p.stock || {};
    const cs = catMap[p.sku] || {};
    const ko = kOffers[p.sku] || {};
    const sig = `${s.available}/${s.reserved}/${s.sold}`;
    next[p.sku] = sig;
    const lag = (v) => (v !== undefined && v !== s.available ? el('span', { class: 'diff' }, v) : v ?? '·');
    return el('tr', { class: prev[p.sku] && prev[p.sku] !== sig ? 'changed' : '' },
      el('td', { class: 'mono' }, p.sku), el('td', {}, p.name), el('td', { class: 'num mono' }, p.shard),
      el('td', { class: 'num mono' }, s.available), el('td', { class: 'num mono' }, s.reserved), el('td', { class: 'num mono' }, s.sold),
      el('td', { class: 'num mono' }, s.version), el('td', { class: 'num mono' }, lag(cs.available)), el('td', { class: 'num mono' }, lag(ko.available)));
  });
  renderCluster.prev = next;
  card('#cl-stock', 'Остатки: источник правды и его копии',
    el('table', {}, el('tr', {}, el('th', {}, 'sku'), el('th', {}, 'товар'), el('th', { class: 'num' }, 'шард'),
      el('th', { class: 'num' }, 'available'), el('th', { class: 'num' }, 'reserved'), el('th', { class: 'num' }, 'sold'), el('th', { class: 'num' }, 'version'),
      el('th', { class: 'num' }, 'в каталоге (Mongo)'), el('th', { class: 'num' }, 'в Kaspi')), rows),
    el('div', { class: 'hint', style: 'margin-top:8px' }, 'Источник правды: PostgreSQL шарды inventory (сильная консистентность). Каталог и Kaspi обновляются событиями stock.changes (eventual consistency): расхождение подсвечено жёлтым и исчезает за миллисекунды.'));

  // shards
  if (shards.ok) {
    card('#cl-shards', 'Шарды inventory',
      el('div', { class: 'hint' }, 'fnv32a(sku) % 16 = бакет, бакет переводится в шард'),
      el('div', { class: 'buckets' }, shards.data.bucketToShard.map((s, b) => el('div', { class: 'bucket s' + s, title: `бакет ${b} → shard-${s}` }, b))),
      el('table', {}, el('tr', {}, el('th', {}, 'шард'), el('th', { class: 'num' }, 'товаров'), el('th', { class: 'num' }, 'броней')),
        (shards.data.shards || []).map((s) => el('tr', {}, el('td', {}, s.name || `shard-${s.shard}`), el('td', { class: 'num mono' }, s.products), el('td', { class: 'num mono' }, s.reservations)))));
  }

  // stats
  if (stats.ok) {
    card('#cl-stats', 'Заказы: GROUP BY ROLLUP (с реплики)',
      el('table', {}, el('tr', {}, el('th', {}, 'канал'), el('th', {}, 'статус'), el('th', { class: 'num' }, 'заказов'), el('th', { class: 'num' }, 'выручка, ₸')),
        (stats.data.rows || []).map((r) => el('tr', { style: r.status === 'ALL' ? 'font-weight:600' : '' },
          el('td', {}, r.channel), el('td', {}, r.status), el('td', { class: 'num mono' }, r.orders), el('td', { class: 'num mono' }, (r.revenueKzt || 0).toLocaleString('ru-RU'))))));
  }
  renderKafka();
  renderLeader();
}

/* =====================================================================
   tabs and timers
   ===================================================================== */
let activeTab = 'flow';
function openTab(name) {
  if (!document.getElementById('tab-' + name)) name = 'flow';
  activeTab = name;
  for (const x of document.querySelectorAll('nav button')) x.classList.toggle('active', x.dataset.tab === name);
  for (const t of document.querySelectorAll('.tab')) t.classList.toggle('active', t.id === 'tab-' + name);
  if (location.hash.slice(1) !== name) history.replaceState(null, '', '#' + name);
  if (name === 'cluster') renderCluster();
}
for (const b of document.querySelectorAll('nav button')) b.addEventListener('click', () => openTab(b.dataset.tab));
window.addEventListener('hashchange', () => openTab(location.hash.slice(1)));
if (location.hash) setTimeout(() => openTab(location.hash.slice(1)));

function every(ms, fn) {
  const tick = async () => { try { await fn(); } catch { /* next tick */ } setTimeout(tick, ms); };
  tick();
}

drawTopology();
bindScenarios();
connectEvents();
loadProducts();
loadSpec();
every(2000, pollHealth);
every(3000, pollKafka);
every(3000, pollLeader);
every(2500, () => (activeTab === 'cluster' && !document.hidden ? renderCluster() : null));
