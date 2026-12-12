// Flash sale through the WHOLE system (order-service -> Kafka -> inventory ->
// payment -> confirm). 1000 buyers, 200 at a time, fight for 50 units.
//   docker run --rm -i --network omnistock_default -v "$PWD/loadtest:/scripts" grafana/k6 run /scripts/flash-sale.js
// Expected: exactly 50 units committed, available = 0, invariantsOk = true.
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter } from 'k6/metrics';
import exec from 'k6/execution';

const ORDERS = __ENV.ORDERS || 'http://order-service:8080';
const INV = __ENV.INVENTORY || 'http://inventory-1:8080';
const STOCK = Number(__ENV.STOCK || 50);
const accepted = new Counter('orders_accepted');
const rejectedFast = new Counter('orders_rejected_precheck');

export const options = {
  scenarios: { sale: { executor: 'shared-iterations', vus: 200, iterations: 1000, maxDuration: '120s' } },
  thresholds: { http_req_failed: ['rate<0.9'] },
};

export function setup() {
  const sku = `FLASH-${Date.now()}`;
  const r = http.post(`${INV}/products`, JSON.stringify({
    sku, name: 'PlayStation 5 Slim (flash sale)', category: 'consoles', priceKzt: 250000,
    attributes: { brand: 'Sony', color: 'white' }, initialStock: STOCK,
  }), { headers: { 'Content-Type': 'application/json' } });
  check(r, { 'product created': (x) => x.status === 201 });
  sleep(1);
  return { sku };
}

export default function (data) {
  const n = exec.scenario.iterationInTest; // unique across all VUs
  const channels = ['KASPI', 'SITE', 'POS'];
  const r = http.post(`${ORDERS}/orders`, JSON.stringify({
    channel: channels[n % 3], customer: `buyer-${n}`,
    items: [{ sku: data.sku, qty: 1 }],
  }), { headers: { 'Content-Type': 'application/json', 'Idempotency-Key': `flash-${data.sku}-${n}` } });
  if (r.status === 201) accepted.add(1);
  else if (r.status === 409) rejectedFast.add(1);
  else console.warn(`unexpected ${r.status}: ${r.body}`);
  check(r, { 'answered 201 or 409': (x) => x.status === 201 || x.status === 409 });
}

export function teardown(data) {
  sleep(8); // let the saga finish (async!)
  const audit = http.get(`${INV}/pos/audit/${data.sku}`).json();
  const product = http.get(`${INV}/products/${data.sku}`).json();
  console.log(`\n===== FLASH SALE ${data.sku}: stock=${STOCK} =====\n` +
    JSON.stringify({ stock: product.stock, audit }, null, 2));
}
