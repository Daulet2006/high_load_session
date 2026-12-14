'use strict';

/* ---------------------------------------------------------------- helpers */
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
  for (const c of kids.flat(Infinity)) {
    if (c === null || c === undefined || c === false) continue;
    n.append(c.nodeType ? c : document.createTextNode(String(c)));
  }
  return n;
}

// put replaces the children of node, skipping empty values.
function put(node, ...kids) {
  node.replaceChildren(...kids.flat(Infinity).filter((c) => c !== null && c !== undefined && c !== false));
}

const SVGNS = 'http://www.w3.org/2000/svg';
function svg(tag, attrs, ...kids) {
  const n = document.createElementNS(SVGNS, tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (k === 'text') n.textContent = v;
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
  const x = d instanceof Date ? d : new Date(d);
  const p = (n, l = 2) => String(n).padStart(l, '0');
  return `${p(x.getHours())}:${p(x.getMinutes())}:${p(x.getSeconds())}.${p(x.getMilliseconds(), 3)}`;
}

// loc reads a localized field of an OpenAPI object (x-i18n extension).
function loc(obj, field) {
  if (!obj) return '';
  const tr = obj['x-i18n'] && obj['x-i18n'][LANG];
  return (tr && tr[field] !== undefined ? tr[field] : obj[field]) ?? '';
}

/* ---------------------------------------------------------------- model */
const SERVICES = ['order', 'inventory-1', 'inventory-2', 'payment', 'catalog', 'channel-sync', 'marketplace'];

// Diagram nodes, SVG coordinates in a 1000 x 440 view.
const NODES = {
  clients:        { x: 120, y: 14,  w: 150, h: 50, ext: true, title: 'd.clients', sub: 'd.clientsSub' },
  etcd:           { x: 340, y: 14,  w: 160, h: 50, ext: true, title: 'd.etcd', sub: 'd.etcdSub' },
  marketplace:    { x: 900, y: 14,  w: 150, h: 50, ext: true, title: 'd.market', sub: 'd.marketSub', svc: ['marketplace'] },
  order:          { x: 120, y: 112, w: 150, h: 72, title: 'd.order', sub: 'd.orderSub', svc: ['order'] },
  inventory:      { x: 340, y: 112, w: 160, h: 72, title: 'd.inventory', sub: 'd.inventorySub', svc: ['inventory-1', 'inventory-2'] },
  payment:        { x: 545, y: 112, w: 150, h: 72, title: 'd.payment', sub: 'd.paymentSub', svc: ['payment'] },
  catalog:        { x: 725, y: 112, w: 150, h: 72, title: 'd.catalog', sub: 'd.catalogSub', svc: ['catalog'] },
  'channel-sync': { x: 900, y: 112, w: 150, h: 72, title: 'd.sync', sub: 'd.syncSub', svc: ['channel-sync'] },
};

// Kafka topics: who writes and who reads.
const TOPICS = [
  { name: 'order.events',     color: 'var(--t-order)', from: 'order',        to: ['inventory'] },
  { name: 'inventory.events', color: 'var(--t-inventory)', from: 'inventory',    to: ['order'] },
  { name: 'payment.commands', color: 'var(--t-paycmd)', from: 'order',        to: ['payment'] },
  { name: 'payment.events',   color: 'var(--t-payevt)', from: 'payment',      to: ['order'] },
  { name: 'stock.changes',    color: 'var(--t-stock)', from: 'inventory',    to: ['catalog', 'channel-sync'] },
  { name: 'product.catalog',  color: 'var(--t-product)', from: 'inventory',    to: ['catalog'] },
  { name: 'stock.sync.dlq',   color: 'var(--t-dlq)', from: 'channel-sync', to: [] },
];
const TOPIC = Object.fromEntries(TOPICS.map((x, i) => [x.name, Object.assign(x, { i, x: 22 + i * 138 + 64, count: 0, last: '' })]));
const BIN_Y = 258, BIN_H = 86;
const API_TAG = { order: 'order-service', inventory: 'inventory-service', payment: 'payment-service', catalog: 'catalog-service',
  'channel-sync': 'channel-sync-service', marketplace: 'marketplace-mock' };

// event-type header ("Envelope.field") -> protobuf message name
const EVENT_NAMES = {
  'OrderEvent.created': 'OrderCreated', 'OrderEvent.confirmed': 'OrderConfirmed', 'OrderEvent.cancelled': 'OrderCancelled',
  'PaymentCommand.request': 'RequestPayment', 'PaymentCommand.refund': 'RequestRefund',
  'PaymentEvent.succeeded': 'PaymentSucceeded', 'PaymentEvent.failed': 'PaymentFailed', 'PaymentEvent.refunded': 'PaymentRefunded',
  'InventoryEvent.reserved': 'StockReserved', 'InventoryEvent.reservation_failed': 'StockReservationFailed',
  'InventoryEvent.expired': 'ReservationExpired', 'InventoryEvent.commit_failed': 'StockCommitFailed',
};
const eventName = (e) => EVENT_NAMES[e.type] || (e.type ? e.type.split('.')[0] : e.topic);

/* ---------------------------------------------------------------- diagram */
const diagram = $('#diagram');
const nodeEls = {};
const binEls = {};
let brokerEls = [];
let parcelLayer;

const bottom = (n, dx = 0) => [n.x + dx, n.y + n.h];
const off = (tp) => (tp.i - 3) * 7;
const route = (from, to) => [from, [from[0], from[1] + 22], [to[0], to[1] - 16], to];
const pathD = (pts) => 'M' + pts.map((p) => p.join(',')).join(' L');

function drawDiagram() {
  diagram.replaceChildren();
  const wires = svg('g');
  const wire = (pts, dash, label, lx, ly, anchor = 'start') => {
    wires.append(svg('path', { d: pathD(pts), class: 'wire' + (dash ? ' dash' : '') }));
    if (label) wires.append(svg('text', { x: lx, y: ly, class: 'wire-label', 'text-anchor': anchor, text: label }));
  };
  wire([[120, 64], [120, 112]], false, 'REST', 126, 92);
  wire([[340, 64], [340, 112]], true, 'lease, fencing', 346, 92);
  wire([[880, 64], [880, 112]], false, 'push', 874, 92, 'end');
  wire([[920, 64], [920, 112]], true, 'webhook', 926, 92);
  wire([[195, 148], [260, 148]], true, 'gRPC', 227, 141, 'middle');

  for (const tp of TOPICS) {
    wires.append(svg('path', { d: pathD(route(bottom(NODES[tp.from], off(tp)), [tp.x, BIN_Y])), style: `stroke:${tp.color};stroke-opacity:.35;stroke-width:1.4;fill:none` }));
    for (const c of tp.to) {
      wires.append(svg('path', { d: pathD(route(bottom(NODES[c], off(tp)), [tp.x, BIN_Y])), style: `stroke:${tp.color};stroke-opacity:.35;stroke-width:1.4;fill:none;stroke-dasharray:3 4` }));
    }
  }
  diagram.append(wires);

  // Kafka drawn as a conveyor belt with one bin per topic
  const belt = svg('g');
  belt.append(svg('rect', { x: 10, y: 236, width: 980, height: 124, class: 'belt' }));
  belt.append(svg('line', { x1: 10, y1: 236, x2: 990, y2: 236, class: 'rail' }));
  belt.append(svg('line', { x1: 10, y1: 360, x2: 990, y2: 360, class: 'rail' }));
  for (let x = 24; x < 990; x += 32) belt.append(svg('circle', { cx: x, cy: 360, r: 4, class: 'roller' }));
  for (const tp of TOPICS) {
    const g = svg('g', { class: 'bin' });
    g.append(svg('rect', { x: tp.x - 62, y: BIN_Y, width: 124, height: BIN_H, rx: 3, class: 'bin-box' }));
    g.append(svg('rect', { x: tp.x - 62, y: BIN_Y, width: 124, height: 5, style: `fill:${tp.color}` }));
    g.append(svg('text', { x: tp.x, y: BIN_Y + 24, 'text-anchor': 'middle', class: 'bin-name', text: tp.name }));
    const cnt = svg('text', { x: tp.x, y: BIN_Y + 55, 'text-anchor': 'middle', class: 'bin-count', text: fmtNum(tp.count) });
    const last = svg('text', { x: tp.x, y: BIN_Y + 75, 'text-anchor': 'middle', class: 'bin-last', text: tp.last });
    g.append(cnt, last);
    belt.append(g);
    binEls[tp.name] = { g, cnt, last };
  }
  belt.append(svg('text', { x: 12, y: 388, class: 'belt-title', text: t('d.kafka') }));
  belt.append(svg('text', { x: 12, y: 407, class: 'belt-note', text: t('d.acks') }));
  belt.append(svg('text', { x: 12, y: 424, class: 'belt-note', text: t('d.key') }));
  brokerEls = [0, 1, 2].map((i) => {
    const x = 560 + i * 146;
    const g = svg('g', { class: 'broker' });
    g.append(svg('rect', { x, y: 376, width: 134, height: 50, rx: 4, class: 'n-box' }));
    g.append(svg('text', { x: x + 67, y: 397, 'text-anchor': 'middle', class: 'n-title', text: `kafka-${i + 1}` }));
    const sub = svg('text', { x: x + 67, y: 415, 'text-anchor': 'middle', class: 'n-sub', text: '' });
    g.append(sub);
    belt.append(g);
    return { g, sub };
  });
  diagram.append(belt);

  for (const [id, n] of Object.entries(NODES)) {
    const g = svg('g', { class: 'n' + (n.ext ? ' n-ext' : '') });
    if (API_TAG[id]) {
      g.setAttribute('role', 'link');
      g.setAttribute('tabindex', '0');
      g.addEventListener('click', () => openApiFor(API_TAG[id]));
      g.addEventListener('keydown', (e) => { if (e.key === 'Enter') openApiFor(API_TAG[id]); });
    }
    g.append(svg('rect', { x: n.x - n.w / 2, y: n.y, width: n.w, height: n.h, rx: 4, class: 'n-box' }));
    const ty = n.h > 60 ? n.y + 28 : n.y + 21;
    g.append(svg('text', { x: n.x, y: ty, 'text-anchor': 'middle', class: 'n-title', text: t(n.title) }));
    const sub = svg('text', { x: n.x, y: ty + 18, 'text-anchor': 'middle', class: 'n-sub', text: t(n.sub) });
    const state = svg('text', { x: n.x, y: ty + 34, 'text-anchor': 'middle', class: 'n-state', text: '' });
    g.append(sub, state);
    diagram.append(g);
    nodeEls[id] = { g, sub, state };
  }
  parcelLayer = svg('g');
  diagram.append(parcelLayer);
  if (clientState.last) clientState(...clientState.last);
  paintHealth();
  paintBrokers();
  paintLeader();
}

let liveParcels = 0;
function move(points, color, dur = 650) {
  if (document.hidden || liveParcels > 80 || matchMedia('(prefers-reduced-motion: reduce)').matches) return Promise.resolve();
  liveParcels++;
  return new Promise((resolve) => {
    const box = svg('rect', { width: 12, height: 12, rx: 2, class: 'parcel', style: `fill:${color}` });
    parcelLayer.append(box);
    const seg = [];
    let total = 0;
    for (let i = 1; i < points.length; i++) {
      const d = Math.hypot(points[i][0] - points[i - 1][0], points[i][1] - points[i - 1][1]);
      seg.push(d);
      total += d;
    }
    const t0 = performance.now();
    const frame = (now) => {
      const k0 = Math.min(1, (now - t0) / dur);
      const e = k0 < .5 ? 2 * k0 * k0 : 1 - Math.pow(-2 * k0 + 2, 2) / 2;
      let dist = e * total, i = 0;
      while (i < seg.length - 1 && dist > seg[i]) { dist -= seg[i]; i++; }
      const k = seg[i] ? dist / seg[i] : 0;
      box.setAttribute('x', points[i][0] + (points[i + 1][0] - points[i][0]) * k - 6);
      box.setAttribute('y', points[i][1] + (points[i + 1][1] - points[i][1]) * k - 6);
      if (k0 < 1) requestAnimationFrame(frame);
      else { box.remove(); liveParcels--; resolve(); }
    };
    requestAnimationFrame(frame);
  });
}

function hit(g) {
  if (!g) return;
  g.classList.add('hit');
  clearTimeout(g._t);
  g._t = setTimeout(() => g.classList.remove('hit'), 500);
}

async function animateEvent(e) {
  const tp = TOPIC[e.topic];
  if (!tp) return;
  hit(nodeEls[tp.from].g);
  await move(route(bottom(NODES[tp.from], off(tp)), [tp.x, BIN_Y]), tp.color);
  hit(binEls[tp.name].g);
  await Promise.all(tp.to.map(async (c) => {
    await move(route(bottom(NODES[c], off(tp)), [tp.x, BIN_Y]).reverse(), tp.color);
    hit(nodeEls[c].g);
    if (c === 'channel-sync' && tp.name === 'stock.changes') {
      await move([[880, 112], [880, 64]], 'var(--ink)', 350);
      hit(nodeEls.marketplace.g);
    }
  }));
}

const HTTP_PATHS = {
  rest: [[120, 64], [120, 112]],
  grpc: [[195, 148], [260, 148]],
  webhook: [[920, 64], [920, 112]],
  syncToOrder: [[840, 184], [840, 204], [170, 204], [170, 184]],
};
// clientState shows on the Customers box what the customer is doing right now.
let clientTimer;
function clientState(key, vars, busy) {
  const n = nodeEls.clients;
  if (!n) return;
  n.g.classList.toggle('busy', !!busy);
  n.sub.textContent = key ? t(key, vars) : t('d.clientsSub');
  clientState.last = key ? [key, vars, busy] : null;
  clearTimeout(clientTimer);
  if (key && !busy) clientTimer = setTimeout(() => clientState(null), 12000);
}

async function animateHttp(kind) {
  const ink = 'var(--ink)';
  if (kind === 'order') {
    await move(HTTP_PATHS.rest, ink, 380);
    hit(nodeEls.order.g);
  } else if (kind === 'kaspi') {
    hit(nodeEls.marketplace.g);
    await move(HTTP_PATHS.webhook, ink, 350);
    hit(nodeEls['channel-sync'].g);
    await move(HTTP_PATHS.syncToOrder, ink, 600);
    hit(nodeEls.order.g);
  } else return;
  await move(HTTP_PATHS.grpc, ink, 300);
  hit(nodeEls.inventory.g);
}

/* ---------------------------------------------------------------- event feed */
const feedEl = $('#feed');
const feedFilter = $('#feed-filter');
const entries = [];
const seen = new Set();
const watchers = new Set();
let paused = false;
let kafkaCount = 0;

function fillFilter() {
  const cur = feedFilter.value;
  put(feedFilter, el('option', { value: '' }, t('feed.all')),
    TOPICS.map((x) => el('option', { value: x.name }, x.name)),
    el('option', { value: 'http' }, t('feed.http')));
  feedFilter.value = cur;
}

function summarize(e) {
  const p = e.payload || {};
  const key = Object.keys(p).find((k) => k !== 'meta');
  const body = key && typeof p[key] === 'object' && !Array.isArray(p[key]) ? p[key] : p;
  const parts = [];
  for (const [k, v] of Object.entries(body)) {
    if (k === 'meta' || k === 'orderId') continue;
    if (Array.isArray(v)) parts.push(k + ' ' + v.map((x) => (x && x.sku ? `${x.sku} ×${x.qty ?? 1}` : JSON.stringify(x))).join(', '));
    else if (v && typeof v === 'object') continue;
    else parts.push(`${k} ${v}`);
  }
  return parts.join(', ');
}

function renderEntry(x, fresh) {
  let row;
  if (x.kind === 'http') {
    const cls = x.status >= 500 || x.status === 0 ? 'code-bad' : x.status >= 400 ? 'code-warn' : 'code-ok';
    row = el('div', { class: 'ev http' + (fresh ? ' fresh' : '') },
      el('div', { class: 'ev-top' },
        el('span', { class: 'ev-name' }, `${x.method} ${x.path}`),
        el('span', { class: 'ev-time' }, clock(x.time))),
      el('div', { class: 'ev-sub' }, el('span', { class: cls }, x.status || 'ERR'), `  ${x.svc}, ${x.ms} ms`),
      el('pre', { class: 'json', html: jsonHTML(x.data) }));
  } else {
    const tp = TOPIC[x.topic] || { color: 'var(--steel)' };
    const sum = summarize(x);
    row = el('div', { class: 'ev' + (fresh ? ' fresh' : ''), style: `border-left-color:${tp.color}` },
      el('div', { class: 'ev-top' },
        el('span', { class: 'ev-name', style: `color:${tp.color}` }, eventName(x)),
        el('span', { class: 'ev-time' }, clock(x.time))),
      el('div', { class: 'ev-sub' }, `${x.topic}  p${x.partition}  key ${short(x.key, 12)}`),
      sum ? el('div', { class: 'ev-sub' }, sum) : null,
      el('pre', { class: 'json', html: jsonHTML({ topic: x.topic, partition: x.partition, offset: x.offset, key: x.key, eventType: x.type, bytesOnWire: x.bytes, payload: x.payload }) }));
  }
  row.addEventListener('click', () => row.classList.toggle('open'));
  return row;
}

function matches(x) {
  const f = feedFilter.value;
  if (!f) return true;
  return f === 'http' ? x.kind === 'http' : x.topic === f;
}

function feedCount() { $('#feed-count').textContent = t('feed.count', { n: fmtNum(kafkaCount) }); }

function addEntry(x, live) {
  entries.push(x);
  if (entries.length > 600) entries.splice(0, entries.length - 600);
  if (x.kind === 'kafka') kafkaCount++;
  feedCount();
  if (paused || !matches(x)) return;
  const empty = $('.empty', feedEl);
  if (empty) empty.remove();
  feedEl.prepend(renderEntry(x, live));
  while (feedEl.childElementCount > 300) feedEl.lastElementChild.remove();
}

function renderFeed() {
  const list = entries.filter(matches).slice(-300).reverse();
  if (!list.length) put(feedEl, el('div', { class: 'empty' }, t('feed.empty')));
  else put(feedEl, list.map((x) => renderEntry(x, false)));
  $('#feed-pause').textContent = t(paused ? 'feed.resume' : 'feed.pause');
  feedCount();
}

feedFilter.addEventListener('change', renderFeed);
$('#feed-pause').addEventListener('click', () => { paused = !paused; renderFeed(); });
$('#feed-clear').addEventListener('click', () => { entries.length = 0; kafkaCount = 0; renderFeed(); });

function onKafka(e, live) {
  const k = `${e.topic}:${e.partition}:${e.offset}`;
  if (seen.has(k)) return;
  seen.add(k);
  const x = Object.assign({ kind: 'kafka' }, e);
  const tp = TOPIC[e.topic];
  if (tp) {
    tp.count++;
    const nm = eventName(e);
    tp.last = nm.length > 21 ? nm.slice(0, 20) + '.' : nm;
    binEls[tp.name].cnt.textContent = fmtNum(tp.count);
    binEls[tp.name].last.textContent = tp.last;
  }
  addEntry(x, live);
  if (live) {
    animateEvent(e);
    for (const w of watchers) w(x);
  }
}

function connectEvents() {
  const es = new EventSource('/api/events');
  es.addEventListener('history', (m) => { for (const e of JSON.parse(m.data) || []) onKafka(e, false); });
  es.addEventListener('event', (m) => onKafka(JSON.parse(m.data), true));
}

/* ---------------------------------------------------------------- HTTP through the console proxy */
async function api(method, url, opts = {}) {
  const { body, headers = {}, quiet = false } = opts;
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
  const res = { status, ms, headers: hdrs, data, text, ok: status >= 200 && status < 300 };
  if (!quiet) {
    const m = url.match(/^\/svc\/([^/]+)(\/.*)?$/);
    addEntry({ kind: 'http', time: new Date(), method, path: m ? m[2] || '/' : url, svc: m ? m[1] : 'console', status, ms, data }, true);
  }
  return res;
}

/* ---------------------------------------------------------------- health, brokers, leader */
let health = {};
let kafkaState = null;
let leaderState = [];

function paintHealth() {
  const up = SERVICES.filter((s) => health[s] && health[s].up).length;
  put($('#lights'), SERVICES.map((s) => el('span', {
    class: 'light ' + (health[s] ? (health[s].up ? 'up' : 'down') : ''),
    title: s + (health[s] ? `, ${health[s].ms} ms` : ''),
  })));
  $('#health-text').textContent = Object.keys(health).length ? t('health', { n: up, t: SERVICES.length }) : '';
  for (const [id, n] of Object.entries(NODES)) {
    if (!n.svc || !nodeEls[id]) continue;
    const down = Object.keys(health).length && !n.svc.every((s) => health[s] && health[s].up);
    nodeEls[id].g.classList.toggle('down', !!down);
    nodeEls[id].state.textContent = down ? t('d.noAnswer') : '';
  }
}

function paintBrokers() {
  if (!kafkaState) return;
  const parts = Object.values(kafkaState.topics || {}).flat();
  (kafkaState.brokers || []).forEach((b, i) => {
    if (!brokerEls[i]) return;
    brokerEls[i].g.classList.toggle('down', !b.up);
    brokerEls[i].sub.textContent = b.up ? t('d.leads', { n: parts.filter((p) => p.leader === b.id).length }) : t('d.stopped');
  });
}

function paintLeader() {
  const cur = leaderState.find((x) => x.ok && x.data.election && x.data.election.currentLeader);
  if (nodeEls.inventory) nodeEls.inventory.sub.textContent = cur ? t('d.leader', { name: cur.data.election.currentLeader }) : t('d.inventorySub');
}

async function pollHealth() {
  const r = await api('GET', '/api/health', { quiet: true });
  if (r.ok) health = r.data || {};
  paintHealth();
}

async function pollKafka() {
  const r = await api('GET', '/api/kafka', { quiet: true });
  if (!r.ok) return;
  kafkaState = r.data;
  paintBrokers();
  if (view === 'cluster') renderKafka();
}

async function pollLeader() {
  const rs = await Promise.all(['inventory-1', 'inventory-2'].map((s) => api('GET', `/svc/${s}/admin/leader`, { quiet: true })));
  leaderState = rs.map((r, i) => ({ svc: i ? 'inventory-2' : 'inventory-1', ok: r.ok, data: r.data }));
  paintLeader();
  if (view === 'cluster') renderLeader();
}

/* ---------------------------------------------------------------- scenarios */
const skuSel = $('#f-sku');
let products = [];
let lastOrder = { id: '', lsn: '' };
let result = { key: 'res.idle', vars: {}, cls: '' };

function say(key, vars = {}, cls = '') {
  result = { key, vars, cls };
  paintResult();
}
function paintResult() {
  const p = $('#result');
  p.className = 'result' + (result.cls ? ' ' + result.cls : '');
  p.textContent = t(result.key, result.vars);
}

function paintProducts() {
  const cur = skuSel.value;
  if (!products.length) {
    put(skuSel, el('option', { value: 'IPHONE-15' }, `IPHONE-15, ${t('try.seed')}`));
    return;
  }
  put(skuSel, products.map((p) => el('option', { value: p.sku },
    `${p.sku}, ${t('try.pcs', { n: p.stock ? p.stock.available : '?' })}, ${fmtNum(p.priceKzt || 0)} ₸`)));
  if (cur && products.some((p) => p.sku === cur)) skuSel.value = cur;
}

async function loadProducts() {
  const r = await api('GET', '/svc/inventory-1/products?limit=200', { quiet: true });
  products = (r.data && r.data.items) || [];
  paintProducts();
}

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
    inv: s ? { available: s.available, reserved: s.reserved, sold: s.sold, version: s.version } : null,
    cat: c ? { available: c.available, version: c.version } : null,
    kaspi: k ? { available: k.available, version: k.version } : null,
  };
}

/* journey: state of the last scenario, redrawn on every change and on language switch */
let J = null;
let jGen = 0;

function stockTable(sku, before, after) {
  const cols = ['available', 'reserved', 'sold', 'version'];
  const row = (key, s, ref) => el('tr', {}, el('td', {}, t(key)),
    cols.map((k) => {
      const v = s && s[k] !== undefined ? s[k] : '';
      const behind = ref && k === 'available' && v !== '' && v !== ref.available;
      return el('td', { class: 'n' + (behind ? ' behind' : '') }, v);
    }));
  return [
    el('h3', {}, t('j.stock', { sku })),
    el('table', {},
      el('tr', {}, el('th', {}, ''), cols.map((c) => el('th', { class: 'n' }, c))),
      row('j.before', before && before.inv),
      row('j.now', after && after.inv),
      row('j.catalog', after && after.cat, after && after.inv),
      row('j.kaspiRow', after && after.kaspi, after && after.inv)),
    el('p', { class: 'small muted' }, t('j.stockNote')),
  ];
}

/* Sequence diagram of one order. Lanes are the participants; rows are what
   happened, in time order, with real times measured from the first request.
   It answers "does the customer wait for all of this?": no, only for row 3. */
const LANES = [
  { id: 'client', x: 90 }, { id: 'order', x: 300, name: 'order', sub: 'q.orderSub' },
  { id: 'kafka', x: 520, name: 'Kafka', sub: 'q.kafkaSub' },
  { id: 'inventory', x: 730, name: 'inventory', sub: 'q.inventorySub' }, { id: 'payment', x: 910, name: 'payment', sub: 'q.paymentSub' },
];
const LANE = Object.fromEntries(LANES.map((l) => [l.id, l]));
const ROW = 34;

function seqArrow(g, x1, x2, y, color, dash) {
  g.append(svg('line', { x1, y1: y, x2, y2: y, class: 'msg' + (dash ? ' dash' : ''), style: `stroke:${color}` }));
  const d = x2 > x1 ? -8 : 8;
  g.append(svg('path', { d: `M${x2},${y} l${d},-4.5 l0,9 z`, style: `fill:${color}` }));
}

function drawSequence(J) {
  const kaspi = J.client === 'kaspi';
  const rows = [];
  const ms = (at) => Math.max(0, Math.round(at - J.t0));
  rows.push({ kind: 'http', from: 'client', to: 'order', label: t(kaspi ? 'q.webhook' : 'q.post'), at: 0, color: 'var(--ink)' });
  rows.push({ kind: 'http', from: 'order', to: 'inventory', label: t('q.grpc'), color: 'var(--steel)', dash: true });
  if (J.replyMs !== undefined) rows.push({ kind: 'http', from: 'order', to: 'client', label: t(kaspi ? 'q.replyKaspi' : 'q.reply'), at: J.replyMs, color: 'var(--green)', reply: true });
  const evs = J.related.slice().sort((a, b) => new Date(a.time) - new Date(b.time));
  for (const x of evs) {
    const tp = TOPIC[x.topic];
    if (!tp || !LANE[tp.from]) continue;
    rows.push({ kind: 'event', from: tp.from, to: tp.to.filter((c) => LANE[c]), label: eventName(x), at: ms(new Date(x.time).getTime()), color: tp.color });
  }
  const final = J.order && (J.order.status === 'CONFIRMED' || J.order.status === 'CANCELLED');
  if (final && J.finalAt) rows.push({ kind: 'http', from: 'order', to: 'client', label: t('q.final', { status: J.order.status }), at: ms(J.finalAt), color: J.order.status === 'CONFIRMED' ? 'var(--green)' : 'var(--red)' });

  const top = 58;
  const freeH = 28;
  const replyIdx = rows.findIndex((x) => x.reply);
  const yOf = (i) => top + 22 + i * ROW + (replyIdx >= 0 && i > replyIdx ? freeH : 0);
  const height = yOf(rows.length) + (final ? 6 : 30);
  const root = svg('svg', { viewBox: `0 0 1000 ${height}`, class: 'seq', role: 'img', 'aria-label': t('q.title') });

  // lanes
  for (const l of LANES) {
    const who = l.id === 'client';
    root.append(svg('line', { x1: l.x, y1: top - 8, x2: l.x, y2: height, class: 'lane-line' }));
    root.append(svg('rect', { x: l.x - 78, y: 4, width: 156, height: 44, rx: 4, class: 'lane-head' + (who ? ' who' : '') }));
    root.append(svg('text', { x: l.x, y: 23, 'text-anchor': 'middle', class: 'lane-name' + (who ? ' who' : ''), text: who ? t(kaspi ? 'q.kaspi' : 'q.customer') : l.name }));
    root.append(svg('text', { x: l.x, y: 39, 'text-anchor': 'middle', class: 'lane-sub', style: who ? 'fill:var(--safety-ink)' : '', text: t(who ? (kaspi ? 'q.kaspiSub' : 'q.customerSub') : l.sub) }));
  }
  // the customer is busy only between the request and the first answer
  if (replyIdx >= 0) {
    root.append(svg('rect', { x: LANE.client.x - 5, y: yOf(0), width: 10, height: yOf(replyIdx) - yOf(0), class: 'lane-wait' }));
    root.append(svg('text', { x: LANE.client.x - 12, y: (yOf(0) + yOf(replyIdx)) / 2 + 4, 'text-anchor': 'end', class: 'msg-time', text: t('q.wait', { ms: J.replyMs }) }));
    const fy = yOf(replyIdx) + 10;
    root.append(svg('rect', { x: 0, y: fy, width: 1000, height: freeH - 6, class: 'free-band' }));
    root.append(svg('text', { x: LANE.client.x + 18, y: fy + 16, class: 'free-text', text: t('q.free') }));
  }

  rows.forEach((row, i) => {
    const y = yOf(i);
    const g = svg('g', { class: i >= (J.seqShown || 0) ? 'seq-row' : '' });
    const x1 = LANE[row.from].x;
    const time = row.at !== undefined ? `+${fmtNum(row.at)} ms` : '';
    if (row.kind === 'http') {
      const x2 = LANE[row.to].x;
      seqArrow(g, x1 + (x2 > x1 ? 6 : -6), x2 + (x2 > x1 ? -6 : 6), y, row.color, row.dash);
      const lx = Math.min(x1, x2) + 12;
      g.append(svg('text', { x: lx, y: y - 7, class: 'msg-label' }, svg('tspan', { text: row.label + '  ' }), svg('tspan', { class: 'msg-time', text: time })));
    } else {
      const k = LANE.kafka.x;
      seqArrow(g, x1 + (k > x1 ? 6 : -6), k + (k > x1 ? -4 : 4), y, row.color, false);
      for (const c of row.to) {
        const x2 = LANE[c].x;
        seqArrow(g, k + (x2 > k ? 4 : -4), x2 + (x2 > k ? -6 : 6), y, row.color, true);
      }
      g.append(svg('circle', { cx: k, cy: y, r: 4.5, style: `fill:${row.color}` }));
      const lx = Math.min(x1, k) + 12;
      g.append(svg('text', { x: lx, y: y - 7, class: 'msg-label', style: `fill:${row.color};font-weight:600` }, svg('tspan', { text: row.label + '  ' }), svg('tspan', { class: 'msg-time', text: time })));
    }
    root.append(g);
  });
  if (!final) root.append(svg('text', { x: LANE.order.x, y: height - 8, 'text-anchor': 'middle', class: 'msg-time', text: t('q.pending') }));
  J.seqShown = rows.length;
  return root;
}

function drawJourney() {
  const box = $('#journey');
  if (!J) {
    put(box, el('h2', {}, t('j.empty')), el('p', { class: 'lede' }, t('j.emptyText')));
    return;
  }
  if (J.kind === 'flash') {
    const r = (k, v, vars) => el('tr', {}, el('td', {}, t(k, vars)), el('td', { class: 'n' }, v));
    put(box,
      el('h2', {}, t('f.title', { sku: J.sku })),
      el('table', {},
        r('f.before', J.before.inv ? J.before.inv.available : '?'),
        r('f.sent', 30),
        r('f.accepted', J.accepted),
        r('f.rejected', J.rejected),
        el('tr', { class: 'total' }, el('td', {}, t('f.confirmed')), el('td', { class: 'n' }, J.st.CONFIRMED || 0)),
        r('f.cancelled', J.st.CANCELLED || 0),
        Object.entries(J.reasons).map(([k, v]) => r('f.reason', v, { r: k })),
        r('f.left', J.after.inv ? J.after.inv.available : '?'),
        r('f.check', t(J.invariantsOk ? 'f.ok' : 'f.broken'))),
      el('p', { class: 'small muted' }, t('f.note')));
    return;
  }

  const o = J.order;
  const st = o ? o.status : 'PENDING';
  const at = {};
  const created = o ? new Date(o.createdAt).getTime() : 0;
  for (const h of J.hist) at[h.to] = created ? Math.max(0, new Date(h.at).getTime() - created) : 0;
  const order = ['PENDING', 'STOCK_RESERVED', st === 'CANCELLED' ? 'CANCELLED' : 'CONFIRMED'];
  const stops = order.map((s, i) => {
    const reached = at[s] !== undefined || s === st;
    const cls = s === 'CANCELLED' ? 'fail' : reached ? (s === st && s !== 'CONFIRMED' ? 'now' : 'done') : '';
    let sub = reached ? (at[s] !== undefined ? `+${at[s]} ms` : '') : t('s.wait');
    if (s === 'CANCELLED') sub = [o.cancelReason, o.refundStatus && 'refund ' + o.refundStatus].filter(Boolean).join(', ');
    else if (reached) sub = [t(`s.${s}.sub`), sub].filter(Boolean).join(', ');
    return el('div', { class: 'stop ' + cls }, el('span', { class: 'num' }, i + 1), el('b', {}, t('s.' + s), ' ', el('code', { class: 'st' }, s)), el('span', {}, sub));
  });

  const chips = J.related.map((x) => {
    const c = (TOPIC[x.topic] || {}).color;
    return el('span', { class: 'chip', style: `border-color:${c};color:${c}` }, eventName(x));
  });
  const hist = J.hist.map((h) => el('tr', {},
    el('td', { class: 'mono' }, `${h.from || 'new'} > ${h.to}`),
    el('td', {}, h.cause),
    el('td', { class: 'n' }, created ? `+${Math.max(0, new Date(h.at).getTime() - created)} ms` : '')));

  put(box,
    el('h2', {}, t(J.title, { id: short(J.id) })),
    el('div', { class: 'journey' }, stops),
    J.t0 ? [el('h3', {}, t('q.title')), el('p', { class: 'small muted', style: 'margin:0;max-width:95ch' }, t('q.lede')), drawSequence(J)] : null,
    chips.length && !J.t0 ? [el('h3', {}, t('j.events')), el('div', { class: 'chips' }, chips)] : null,
    hist.length ? [el('h3', {}, t('j.history')), el('table', {},
      el('tr', {}, el('th', {}, t('j.change')), el('th', {}, t('j.cause')), el('th', { class: 'n' }, t('j.after'))), hist)] : null,
    stockTable(J.sku, J.before, J.after));
}

async function track(orderId, sku, before, title, timing = {}) {
  const gen = ++jGen;
  J = Object.assign({ kind: 'order', id: orderId, sku, before, after: null, order: null, hist: [], related: [], title }, timing);
  // events may have arrived before the order id was known
  for (const x of entries) if (x.kind === 'kafka' && x.key === orderId && !J.related.includes(x)) J.related.push(x);
  const me = J;
  const watcher = (x) => { if (x.key === orderId) { me.related.push(x); if (gen === jGen) drawJourney(); } };
  watchers.add(watcher);
  drawJourney();
  const t0 = Date.now();
  while (gen === jGen && Date.now() - t0 < 60000) {
    const [o, h] = await Promise.all([
      api('GET', `/svc/order/orders/${orderId}?consistency=strong`, { quiet: true }),
      api('GET', `/svc/order/orders/${orderId}/history`, { quiet: true }),
    ]);
    if (o.ok) me.order = o.data.order;
    if (h.ok) me.hist = h.data.history || [];
    const done = me.order && (me.order.status === 'CONFIRMED' || me.order.status === 'CANCELLED');
    if (done) {
      me.finalAt = Date.now();
      if (me.client !== 'kaspi' && gen === jGen) clientState('d.sees', { status: me.order.status }, false);
    }
    if (gen === jGen) drawJourney();
    if (done) break;
    await sleep(350);
  }
  for (let i = 0; i < 6 && gen === jGen; i++) {
    me.after = await stockOf(sku);
    if (gen === jGen) drawJourney();
    await sleep(700);
  }
  watchers.delete(watcher);
  loadProducts();
}

function orderBody() {
  return {
    channel: $('#f-channel').value,
    customer: $('#f-customer').value || 'aidar',
    items: [{ sku: skuSel.value, qty: Math.max(1, +$('#f-qty').value || 1) }],
  };
}

function failMsg(r) {
  return { status: r.status || 'ERR', msg: (r.data && r.data.error) || r.text || '' };
}

async function placeOrder(title, quietResult) {
  const body = orderBody();
  const sku = body.items[0].sku;
  const before = await stockOf(sku);
  animateHttp('order');
  clientState('d.waiting', {}, true);
  const t0 = Date.now();
  const r = await api('POST', '/svc/order/orders', { body, headers: { 'Idempotency-Key': 'web-' + rid() } });
  if (r.status === 201) {
    clientState('d.got', { ms: r.ms }, false);
    lastOrder = { id: r.data.order.id, lsn: r.data.writeLsn };
    if (!quietResult) say('res.created', { id: short(lastOrder.id), ms: r.ms }, 'ok');
    await track(lastOrder.id, sku, before, title, { t0, replyMs: r.ms, client: 'web' });
  } else {
    clientState(null);
    say('res.error', failMsg(r), 'bad');
  }
  return r;
}

function busy(btn, fn) {
  return async () => {
    btn.disabled = true;
    try { await fn(); } catch (err) { say('res.error', { status: 'JS', msg: String(err) }, 'bad'); } finally { btn.disabled = false; }
  };
}

let kaspiDown = false;
function paintOutage() { $('#a-outage').textContent = t(kaspiDown ? 'act.outageOff' : 'act.outageOn'); }

function bindScenarios() {
  const b = (id, fn) => { const btn = $(id); btn.addEventListener('click', busy(btn, fn)); };

  b('#a-order', () => placeOrder('j.order'));

  b('#a-payfail', async () => {
    const prev = await api('GET', '/svc/payment/admin/chaos', { quiet: true });
    await api('POST', '/svc/payment/admin/chaos', { body: { failRate: 1, delayMs: 0 } });
    let r;
    try {
      r = await placeOrder('j.payfail', true);
    } finally {
      await api('POST', '/svc/payment/admin/chaos', { body: prev.ok ? prev.data : { failRate: 0, delayMs: 0 } });
    }
    if (r && r.status === 201) say('res.payfail', {}, 'ok');
  });

  b('#a-kaspi', async () => {
    const sku = skuSel.value;
    const before = await stockOf(sku);
    animateHttp('kaspi');
    const t0 = Date.now();
    const r = await api('POST', '/svc/marketplace/simulate/kaspi-order', {
      body: { customer: 'kaspi-' + rid().slice(0, 4), items: [{ sku, qty: 1 }], duplicates: 5 },
    });
    if (!r.ok) { say('res.error', failMsg(r), 'bad'); return; }
    const resp = r.data.responses || [];
    const ids = [...new Set(resp.map((x) => x.orderId).filter(Boolean))];
    say('res.kaspi', { sent: r.data.webhooksSent, n: ids.length, rep: resp.filter((x) => x.replayed).length }, ids.length === 1 ? 'ok' : 'bad');
    if (ids[0]) { lastOrder = { id: ids[0], lsn: '' }; await track(ids[0], sku, before, 'j.kaspi', { t0, replyMs: r.ms, client: 'kaspi' }); }
  });

  b('#a-flash', async () => {
    const sku = skuSel.value;
    const before = await stockOf(sku);
    say('res.flashRun');
    // every buyer is a separate customer with their own wallet
    const res = await Promise.all(Array.from({ length: 30 }, (_, i) =>
      api('POST', '/svc/order/orders', {
        body: { channel: 'SITE', customer: `buyer-${rid().slice(0, 5)}-${i}`, items: [{ sku, qty: 1 }] },
        headers: { 'Idempotency-Key': 'flash-' + rid() }, quiet: true,
      })));
    const ids = res.filter((r) => r.status === 201).map((r) => r.data.order.id);
    const rejected = res.filter((r) => r.status === 409).length;
    say('res.flashWait', { acc: ids.length, rej: rejected });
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
    jGen++;
    J = { kind: 'flash', sku, before, after, accepted: ids.length, rejected, st, reasons, invariantsOk: audit.ok && audit.data.invariantsOk };
    drawJourney();
    say('res.flash', { ok: st.CONFIRMED || 0, stock: before.inv ? before.inv.available : '?' }, J.invariantsOk ? 'ok' : 'bad');
    loadProducts();
  });

  b('#a-restock', async () => {
    const r = await api('POST', `/svc/inventory-1/products/${encodeURIComponent(skuSel.value)}/restock`, { body: { qty: 10 } });
    if (r.ok) say('res.restock', {}, 'ok'); else say('res.error', failMsg(r), 'bad');
    loadProducts();
  });

  b('#a-outage', async () => {
    const cur = await api('GET', '/svc/marketplace/channels/kaspi/offers', { quiet: true });
    const down = !(cur.ok && cur.data.down);
    await api('POST', '/svc/marketplace/admin/outage', { body: { channel: 'kaspi', down } });
    kaspiDown = down;
    paintOutage();
    say(down ? 'res.outageOn' : 'res.outageOff', {}, down ? 'bad' : 'ok');
  });

  b('#a-dlq', async () => {
    const r = await api('POST', '/svc/channel-sync/admin/dlq/replay');
    if (r.ok) say('res.dlq', { read: r.data.read, ok: r.data.delivered, bad: r.data.deadAgain }, r.data.deadAgain ? 'bad' : 'ok');
    else say('res.error', failMsg(r), 'bad');
  });
}

async function syncOutage() {
  const cur = await api('GET', '/svc/marketplace/channels/kaspi/offers', { quiet: true });
  kaspiDown = !!(cur.ok && cur.data.down);
  paintOutage();
}

/* ---------------------------------------------------------------- API reference (OpenAPI 3) */
let spec = null;
const ops = [];
let curOp = null;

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
  showOp(ops.find((o) => o.path === '/orders' && o.method === 'post') || ops[0]);
}

function renderOpList() {
  if (!spec) return;
  const q = $('#ep-search').value.trim().toLowerCase();
  const list = $('#ep-list');
  list.replaceChildren();
  for (const tag of spec.tags) {
    const mine = ops.filter((o) => o.op.tags[0] === tag.name &&
      (!q || `${o.method} ${o.path} ${o.op.summary} ${loc(o.op, 'summary')} ${tag.name}`.toLowerCase().includes(q)));
    if (!mine.length) continue;
    list.append(el('div', { class: 'svc-name' }, tag.name, el('small', {}, loc(tag, 'description'))));
    for (const o of mine) {
      o.btn = el('button', { class: 'ep', title: loc(o.op, 'summary'), 'aria-current': String(o === curOp), onclick: () => showOp(o) },
        el('span', { class: 'verb ' + o.method }, o.method.toUpperCase()),
        el('span', { class: 'path' }, o.path));
      list.append(o.btn);
    }
  }
}
$('#ep-search').addEventListener('input', renderOpList);

function openApiFor(tag) {
  $('#ep-search').value = tag;
  renderOpList();
  const first = ops.find((o) => o.op.tags[0] === tag);
  if (first) showOp(first);
  openView('api');
}

const deref = (s) => (s && s.$ref ? spec.components.schemas[s.$ref.split('/').pop()] : s);

function schemaView(s, depth = 0) {
  s = deref(s);
  if (!s) return el('span', {});
  if (s.type === 'array') return el('span', {}, el('span', { class: 'ty' }, 'array of '), schemaView(s.items, depth));
  if (s.type !== 'object' || !s.properties) {
    return el('span', {}, el('span', { class: 'ty' }, s.type || 'any'), s.enum ? ' ' + s.enum.join(' | ') : null);
  }
  const req = new Set(s.required || []);
  return el('div', { style: depth ? 'margin-left:18px' : '' }, Object.entries(s.properties).map(([k, v]) => {
    const d = deref(v);
    const nested = d && d.type === 'object' && d.properties && depth < 2;
    return el('div', {}, `${k}${req.has(k) ? '*' : ''}: `, nested ? el('span', {}, '{', schemaView(d, depth + 1), '}') : schemaView(v, depth + 1));
  }));
}

function directFor(o, proxy) {
  const proxies = o.servers.filter((s) => !s.url.startsWith('http'));
  const directs = o.servers.filter((s) => s.url.startsWith('http'));
  const i = proxies.findIndex((s) => s.url === proxy);
  return (directs[i] || directs[0] || { url: location.origin }).url;
}

function showOp(o) {
  if (!o) return;
  curOp = o;
  for (const x of ops) if (x.btn) x.btn.setAttribute('aria-current', String(x === o));
  const box = $('#ep-detail');
  const op = o.op;
  const inputs = [];
  const proxies = o.servers.filter((s) => !s.url.startsWith('http'));
  const serverSel = el('select', {}, proxies.map((s) => el('option', { value: s.url }, loc(s, 'description') + (s.url ? `  ${s.url}` : ''))));

  const rows = (op.parameters || []).map((p) => {
    let val = p.example !== undefined ? String(p.example) : '';
    if (p.name === 'id' || p.name === 'orderId') val = lastOrder.id || val;
    if (p.name === 'minLsn') val = lastOrder.lsn || '';
    if (p.name === 'Idempotency-Key') val = 'web-' + rid();
    const input = p.schema && p.schema.enum
      ? el('select', {}, p.required ? null : el('option', { value: '' }, ''), p.schema.enum.map((v) => el('option', { value: v, selected: String(v) === val }, v)))
      : el('input', { type: 'text', value: val, placeholder: p.schema && p.schema.type === 'integer' ? t('api.number') : '' });
    inputs.push({ p, input });
    return [
      el('label', {}, p.name, p.required ? el('span', { class: 'req' }, ' *') : null, el('small', {}, p.in)),
      input,
      el('div', { class: 'hint' }, loc(p, 'description')),
    ];
  });

  let bodyArea = null;
  const json = op.requestBody && op.requestBody.content['application/json'];
  if (json) {
    bodyArea = el('textarea', { class: 'body', spellcheck: 'false', 'aria-label': t('api.body') });
    bodyArea.value = JSON.stringify(json.example || {}, null, 2);
  }

  const out = el('div', {});
  const curlPre = el('pre', { class: 'json' });
  const isSSE = o.path === '/api/events';
  const sendBtn = el('button', { class: 'btn go', disabled: isSSE }, t('api.send'));

  function build() {
    let path = o.path;
    const q = new URLSearchParams();
    const headers = {};
    for (const { p, input } of inputs) {
      const v = input.value.trim();
      if (p.in === 'path') path = path.replace(`{${p.name}}`, encodeURIComponent(v));
      else if (v === '') continue;
      else if (p.in === 'query') q.set(p.name, v);
      else if (p.in === 'header') headers[p.name] = v;
    }
    const qs = q.toString() ? '?' + q : '';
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
        put(out, el('p', { class: 'result bad' }, t('api.badJson', { msg: err.message })));
        return;
      }
    }
    sendBtn.disabled = true;
    const sentAt = Date.now() - 50;
    let n = 0;
    const evBox = el('div', {});
    const watcher = (x) => {
      if (new Date(x.time).getTime() < sentAt) return;
      n++;
      evBox.prepend(renderEntry(x, true));
    };
    watchers.add(watcher);
    if (o.path === '/orders' && o.method === 'post') animateHttp('order');
    const r = await api(o.method.toUpperCase(), url, { body, headers });
    sendBtn.disabled = false;
    if (o.path === '/orders' && r.status === 201) lastOrder = { id: r.data.order.id, lsn: r.data.writeLsn };
    const shown = ['x-write-lsn', 'x-served-by', 'idempotent-replayed', 'location'];
    const hdrs = shown.filter((h) => r.headers.get(h)).map((h) => el('div', {}, el('b', {}, h), ': ', r.headers.get(h)));
    const evHead = el('h3', {}, t('api.after'));
    put(out,
      el('h3', {}, t('api.response')),
      el('div', { class: 'status-line' }, el('span', { class: 'code c' + String(r.status)[0] }, r.status || 'ERR'), el('span', { class: 'muted' }, `${r.ms} ms`)),
      hdrs.length ? el('div', { class: 'headers' }, hdrs) : null,
      el('pre', { class: 'json', html: jsonHTML(r.data) }),
      evHead, evBox);
    setTimeout(() => {
      watchers.delete(watcher);
      evHead.textContent = n ? t('api.afterN', { n }) : t('api.afterNone');
    }, 5000);
  });

  const flow = loc(op, 'x-flow');
  const codes = Object.entries(op.responses || {}).map(([c, r]) => [el('code', {}, c), el('span', {}, loc(r, 'description'))]);

  put(box,
    el('div', { class: 'ep-head' },
      el('span', { class: 'verb ' + o.method }, o.method.toUpperCase()),
      el('span', { class: 'path' }, o.path),
      el('span', { class: 'svc' }, op.tags[0])),
    el('h2', { class: 'ep-title' }, loc(op, 'summary')),
    el('p', { class: 'ep-desc' }, loc(op, 'description')),
    flow && flow.length ? [el('h3', {}, t('api.inside')), el('ol', { class: 'inside' }, flow.map((s) => el('li', {}, s)))] : null,
    op['x-events'] ? [el('h3', {}, t('api.publishes')), el('div', { class: 'chips publishes' }, op['x-events'].map((s) => el('span', { class: 'chip' }, s)))] : null,
    el('h3', {}, t('api.request')),
    isSSE ? el('p', { class: 'muted' }, t('api.sse')) : null,
    el('div', { class: 'form' }, el('label', {}, t('api.server')), serverSel, rows.flat()),
    bodyArea ? [el('h3', {}, t('api.body') + ', application/json'), bodyArea,
      json.schema ? el('details', { class: 'more' }, el('summary', {}, t('api.fields')), el('div', { class: 'schema' }, schemaView(json.schema))) : null] : null,
    el('div', { class: 'row' }, sendBtn),
    out,
    el('h3', {}, t('api.codes')), el('div', { class: 'codes' }, codes.flat()),
    el('h3', {}, t('api.curl')), curlPre);

  box.oninput = updateCurl;
  box.onchange = updateCurl;
  updateCurl();
}

/* ---------------------------------------------------------------- cluster */
function card(id, title, lede, ...content) {
  put($(id), el('h2', {}, t(title)), lede ? el('p', { class: 'lede' }, t(lede)) : null, content);
}
const tag = (cls, text) => el('span', { class: 'tag ' + cls }, text);
const facts = (pairs) => el('dl', { class: 'facts' }, pairs.map(([k, v]) => [el('dt', {}, t(k)), el('dd', {}, v)]));

function renderKafka() {
  const k = kafkaState;
  if (!k) return;
  const parts = Object.values(k.topics || {}).flat();
  const brokers = el('div', { class: 'brokers' }, (k.brokers || []).map((b) =>
    el('div', { class: 'brk' + (b.up ? '' : ' down') }, el('b', {}, b.addr.split(':')[0]),
      el('div', {}, b.up ? t('c.up', { n: parts.filter((p) => p.leader === b.id).length }) : t('c.stopped')))));
  const rows = Object.keys(k.topics || {}).sort().map((name) => el('tr', {},
    el('td', { class: 'mono', style: `color:${(TOPIC[name] || {}).color || 'inherit'}` }, name),
    el('td', {}, el('div', { class: 'parts' }, k.topics[name].map((p) => {
      const lost = p.leader < 0;
      const shortIsr = (p.isr || []).length < (p.replicas || []).length;
      return el('span', { class: 'part' + (lost ? ' lost' : shortIsr ? ' short' : ''),
        title: `partition ${p.id}: leader ${p.leader}, replicas [${p.replicas}], ISR [${p.isr}]` }, `p${p.id} L${p.leader} ${(p.isr || []).length}/3`);
    })))));
  card('#c-kafka', 'c.kafka', 'c.kafkaLede', brokers,
    el('table', {}, el('tr', {}, el('th', {}, t('c.topic')), el('th', {}, t('c.partitions'))), rows),
    el('div', { class: 'legend' },
      el('span', {}, el('span', { class: 'part' }, '3/3'), ' ', t('c.lgOk')),
      el('span', {}, el('span', { class: 'part short' }, '2/3'), ' ', t('c.lgShort')),
      el('span', {}, el('span', { class: 'part lost' }, 'L-1'), ' ', t('c.lgLost'))),
    el('p', { class: 'small muted' }, t('c.kafkaTip')),
    k.error ? el('p', { class: 'result bad' }, k.error) : null);
}

function renderLeader() {
  const rows = leaderState.map((x) => {
    const e = x.ok && x.data.election;
    return el('tr', {}, el('td', { class: 'mono' }, x.svc),
      el('td', {}, x.ok ? (e.isLeader ? tag('lead', t('c.isLeader')) : tag('', t('c.follower'))) : tag('bad', t('c.noAnswer'))),
      el('td', { class: 'n' }, e && e.isLeader ? e.fencingToken : ''));
  });
  const any = leaderState.find((x) => x.ok);
  const fence = any ? (any.data.fence || []).map((f) => el('tr', {}, el('td', {}, `shard-${f.shard}`), el('td', { class: 'n' }, f.token), el('td', { class: 'mono' }, f.holder))) : [];
  const leader = leaderState.find((x) => x.ok && x.data.election.isLeader);
  const stall = el('button', { class: 'btn alarm', disabled: !leader }, t('c.stall'));
  const note = el('p', { class: 'small muted' }, '');
  stall.addEventListener('click', busy(stall, async () => {
    const r = await api('POST', `/svc/${leader.svc}/admin/expirer/stall?seconds=12`);
    note.textContent = r.ok ? t('c.stallDone') : t('res.error', failMsg(r));
  }));
  card('#c-leader', 'c.leader', 'c.leaderLede',
    el('table', {}, el('tr', {}, el('th', {}, t('c.inst')), el('th', {}, t('c.role')), el('th', { class: 'n' }, t('c.token'))), rows),
    el('h3', {}, t('c.fence')),
    el('table', {}, el('tr', {}, el('th', {}, t('c.shard')), el('th', { class: 'n' }, t('c.token')), el('th', {}, t('c.writer'))), fence),
    el('div', { class: 'row' }, stall), note);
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
  if (view !== 'cluster') return;
  const down = (svc) => el('p', { class: 'result bad' }, t('c.svcDown', { svc }));

  if (pg.ok) {
    const reps = (pg.data.primary && pg.data.primary.replicas) || [];
    const r = pg.data.replica || {};
    card('#c-pg', 'c.pg', 'c.pgLede',
      facts([
        ['c.lsn', el('span', { class: 'mono' }, pg.data.primaryLsn)],
        ['c.mode', pg.data.synchronousStandbyNames ? tag('warn', `${t('c.sync')}: ${pg.data.synchronousStandbyNames}`) : tag('ok', t('c.async'))],
        ['c.replayed', el('span', { class: 'mono' }, r.replayLsn || pg.data.replicaError || '')],
        ['c.delay', el('span', { class: 'mono' }, r.recoveryMinApplyDelay || '0')],
      ]),
      reps.length
        ? el('table', { style: 'margin-top:12px' },
          el('tr', {}, el('th', {}, t('c.standby')), el('th', {}, t('c.state')), el('th', { class: 'n' }, t('c.lagBytes')), el('th', { class: 'n' }, t('c.lagMs'))),
          reps.map((x) => el('tr', {}, el('td', { class: 'mono' }, x.application), el('td', {}, `${x.state}, ${x.syncState}`),
            el('td', { class: 'n' }, fmtNum(x.lagBytes)), el('td', { class: 'n' }, Math.round(x.replayLagMs)))))
        : el('p', { class: 'result bad' }, t('c.noReplica')));
  } else card('#c-pg', 'c.pg', null, down('order-service'));

  if (mongo.ok) {
    card('#c-mongo', 'c.mongo', 'c.mongoLede',
      facts([
        ['c.term', el('span', { class: 'mono' }, `${mongo.data.set}, ${mongo.data.electionTerm}`)],
        ['c.rw', el('span', { class: 'mono' }, `${mongo.data.readPreference} / w:${mongo.data.writeConcern}`)],
      ]),
      el('table', { style: 'margin-top:12px' },
        el('tr', {}, el('th', {}, t('c.node')), el('th', {}, t('c.role')), el('th', { class: 'n' }, t('c.lagS'))),
        (mongo.data.members || []).map((m) => el('tr', {}, el('td', { class: 'mono' }, m.name),
          el('td', {}, tag(m.state === 'PRIMARY' ? 'lead' : m.healthy ? '' : 'bad', m.state)),
          el('td', { class: 'n' }, m.lagSeconds !== undefined ? m.lagSeconds : '')))),
      el('p', { class: 'small muted' }, t('c.mongoTip')));
  } else card('#c-mongo', 'c.mongo', null, down('catalog-service'));

  const bs = breakers.ok ? breakers.data : {};
  const chRow = (ch, offers) => el('tr', {}, el('td', { class: 'mono' }, ch),
    el('td', {}, tag(bs[ch] === 'OPEN' ? 'bad' : bs[ch] === 'HALF_OPEN' ? 'warn' : 'ok', bs[ch] || '')),
    el('td', {}, offers.ok && offers.data.down ? tag('bad', '503') : tag('ok', t('c.reachable'))),
    el('td', { class: 'n' }, offers.ok ? Object.keys(offers.data.offers || {}).length : ''),
    el('td', { class: 'n' }, offers.ok ? offers.data.staleUpdatesIgnored : ''));
  card('#c-channels', 'c.channels', 'c.channelsLede',
    el('table', {}, el('tr', {}, el('th', {}, t('c.channel')), el('th', {}, t('c.breaker')), el('th', {}, t('c.api')),
      el('th', { class: 'n' }, t('c.offers')), el('th', { class: 'n' }, t('c.stale'))),
    chRow('kaspi', kaspi), chRow('site', site)));

  const c = chaos.ok ? chaos.data : { failRate: 0, delayMs: 0 };
  const fr = el('input', { type: 'number', min: 0, max: 1, step: 0.1, value: c.failRate, style: 'width:90px' });
  const dl = el('input', { type: 'number', min: 0, step: 100, value: c.delayMs, style: 'width:100px' });
  const save = el('button', { class: 'btn' }, t('c.apply'));
  save.addEventListener('click', busy(save, () => api('POST', '/svc/payment/admin/chaos', { body: { failRate: +fr.value, delayMs: +dl.value } })));
  const a = audit.ok ? audit.data : {};
  const payEl = $('#c-pay');
  if (!payEl.contains(document.activeElement)) {
    card('#c-pay', 'c.pay', 'c.payLede',
      el('div', { class: 'row' }, el('label', { class: 'field' }, t('c.failRate'), fr), el('label', { class: 'field' }, t('c.delayMs'), dl), save),
      el('div', { style: 'margin-top:14px' }, facts([
        ['c.sum', a.sumOfAllEntries ?? ''],
        ['c.unbalanced', a.unbalancedTransactions ?? ''],
        ['c.retries', a.serializationRetries ?? ''],
        ['c.invariants', a.invariantsOk ? tag('ok', t('c.ok')) : tag('bad', t('c.broken'))],
      ])));
  }

  const catMap = {};
  for (const d of (cat.ok && cat.data.items) || []) catMap[d._id || d.sku] = d.stock || {};
  const kOffers = (kaspi.ok && kaspi.data.offers) || {};
  const prev = renderCluster.prev || {};
  const next = {};
  const rows = ((inv.ok && inv.data.items) || []).map((p) => {
    const s = p.stock || {};
    const cs = catMap[p.sku] || {};
    const ko = kOffers[p.sku] || {};
    const sig = `${s.available}/${s.reserved}/${s.sold}`;
    next[p.sku] = sig;
    const copy = (v) => el('td', { class: 'n' + (v !== undefined && v !== s.available ? ' behind' : '') }, v ?? '');
    return el('tr', { class: prev[p.sku] && prev[p.sku] !== sig ? 'moved' : '' },
      el('td', { class: 'mono' }, p.sku), el('td', {}, p.name), el('td', { class: 'n' }, p.shard),
      el('td', { class: 'n' }, s.available), el('td', { class: 'n' }, s.reserved), el('td', { class: 'n' }, s.sold),
      el('td', { class: 'n' }, s.version), copy(cs.available), copy(ko.available));
  });
  renderCluster.prev = next;
  card('#c-stock', 'c.stock', 'c.stockLede',
    el('table', {}, el('tr', {}, el('th', {}, 'sku'), el('th', {}, t('c.product')), el('th', { class: 'n' }, t('c.shard')),
      ['available', 'reserved', 'sold', 'version'].map((h) => el('th', { class: 'n' }, h)),
      el('th', { class: 'n' }, t('c.inCatalog')), el('th', { class: 'n' }, t('c.inKaspi'))), rows));

  if (shards.ok) {
    card('#c-shards', 'c.shards', 'c.shardsLede',
      el('div', { class: 'buckets' }, shards.data.bucketToShard.map((s, b) => el('div', { class: 'bucket s' + s, title: `bucket ${b}: shard-${s}` }, b))),
      el('table', {}, el('tr', {}, el('th', {}, t('c.shard')), el('th', { class: 'n' }, t('c.products')), el('th', { class: 'n' }, t('c.reservations'))),
        (shards.data.shards || []).map((s) => el('tr', {}, el('td', {}, s.name || `shard-${s.shard}`), el('td', { class: 'n' }, s.products), el('td', { class: 'n' }, s.reservations)))));
  } else card('#c-shards', 'c.shards', null, down('inventory-1'));

  if (stats.ok) {
    card('#c-stats', 'c.stats', 'c.statsLede',
      el('table', {}, el('tr', {}, el('th', {}, t('c.channel')), el('th', {}, t('c.status')), el('th', { class: 'n' }, t('c.orders')), el('th', { class: 'n' }, t('c.revenue'))),
        (stats.data.rows || []).map((r) => el('tr', { class: r.status === 'ALL' ? 'total' : '' },
          el('td', {}, r.channel), el('td', {}, r.status), el('td', { class: 'n' }, r.orders), el('td', { class: 'n' }, fmtNum(r.revenueKzt || 0))))));
  } else card('#c-stats', 'c.stats', null, down('order-service'));

  renderKafka();
  renderLeader();
}

/* ---------------------------------------------------------------- tabs, language, timers */
let view = 'flow';
function openView(name) {
  if (!document.getElementById('view-' + name)) name = 'flow';
  view = name;
  for (const b of document.querySelectorAll('.tabs button')) b.setAttribute('aria-selected', String(b.dataset.view === name));
  for (const s of document.querySelectorAll('.view')) s.classList.toggle('on', s.id === 'view-' + name);
  if (location.hash.slice(1) !== name) history.replaceState(null, '', location.search + '#' + name);
  if (name === 'cluster') renderCluster();
}
for (const b of document.querySelectorAll('.tabs button')) b.addEventListener('click', () => openView(b.dataset.view));
window.addEventListener('hashchange', () => openView(location.hash.slice(1)));

function setLang(l) {
  if (!I18N[l]) return;
  LANG = l;
  localStorage.setItem('omnistock.lang', l);
  applyStatic();
  drawDiagram();
  fillFilter();
  renderFeed();
  paintProducts();
  paintResult();
  paintOutage();
  drawJourney();
  renderOpList();
  if (curOp) showOp(curOp);
  if (view === 'cluster') renderCluster();
}
for (const b of document.querySelectorAll('.langs button')) b.addEventListener('click', () => setLang(b.dataset.lang));

function paintTheme() {
  const cur = document.documentElement.dataset.theme;
  for (const b of document.querySelectorAll('.themes button')) b.setAttribute('aria-pressed', String(b.dataset.themeSet === cur));
}
for (const b of document.querySelectorAll('.themes button')) {
  b.addEventListener('click', () => {
    document.documentElement.dataset.theme = b.dataset.themeSet;
    localStorage.setItem('omnistock.theme', b.dataset.themeSet);
    paintTheme();
  });
}

// 1, 2, 3 switch tabs (handy while presenting)
document.addEventListener('keydown', (e) => {
  if (e.ctrlKey || e.metaKey || e.altKey || /^(INPUT|TEXTAREA|SELECT)$/.test(document.activeElement.tagName)) return;
  const v = { 1: 'flow', 2: 'api', 3: 'cluster' }[e.key];
  if (v) openView(v);
});

// every runs fn periodically, but not while the browser tab is hidden.
function every(ms, fn) {
  const tick = async () => {
    if (!document.hidden) { try { await fn(); } catch { /* next tick */ } }
    setTimeout(tick, ms);
  };
  tick();
}

applyStatic();
paintTheme();
drawDiagram();
fillFilter();
renderFeed();
paintResult();
paintOutage();
drawJourney();
bindScenarios();
connectEvents();
loadProducts();
syncOutage();
loadSpec();
openView(location.hash.slice(1) || 'flow');
every(5000, pollHealth);
every(5000, pollKafka);
every(4000, pollLeader);
every(4000, () => (view === 'cluster' ? renderCluster() : null));
