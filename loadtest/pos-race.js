// Isolation-level race test for POS sales.
//   docker run --rm -i --network omnistock_default -v "$PWD/loadtest:/scripts" grafana/k6 run -e MODE=naive /scripts/pos-race.js
// 300 concurrent sales of 1 unit against a stock of 50.
// Correct result: exactly 50 succeed, 250 get 409, invariantsOk = true.
import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const INV = __ENV.INVENTORY || 'http://inventory-1:8080';
const MODE = __ENV.MODE || 'atomic';
const STOCK = Number(__ENV.STOCK || 50);
const sold = new Counter('sales_ok');
const rejected = new Counter('sales_rejected');

export const options = {
  scenarios: { race: { executor: 'shared-iterations', vus: 100, iterations: 300, maxDuration: '60s' } },
};

export function setup() {
  const sku = `POS-${MODE}-${Date.now()}`;
  const r = http.post(`${INV}/products`, JSON.stringify({
    sku, name: `Race test (${MODE})`, category: 'test', priceKzt: 1000, initialStock: STOCK,
  }), { headers: { 'Content-Type': 'application/json' } });
  check(r, { 'product created': (x) => x.status === 201 });
  return { sku };
}

export default function (data) {
  const r = http.post(`${INV}/pos/sales`, JSON.stringify({ sku: data.sku, qty: 1, mode: MODE }),
    { headers: { 'Content-Type': 'application/json' } });
  if (r.status === 200) sold.add(1);
  else if (r.status === 409) rejected.add(1);
  check(r, { 'answered 200 or 409': (x) => x.status === 200 || x.status === 409 });
}

export function teardown(data) {
  const audit = http.get(`${INV}/pos/audit/${data.sku}`).json();
  console.log(`\n===== MODE=${MODE}  stock=${STOCK} =====\n` + JSON.stringify(audit, null, 2));
}
