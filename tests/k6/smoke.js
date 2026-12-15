// Smoke test: one user, a handful of iterations. Proves the deployment works end to end:
// the API is up, publishing to Kafka succeeds and the app consumes its own event.
//   k6 run tests/k6/smoke.js                       (API on http://127.0.0.1:8080)
//   k6 run -e BASE_URL=https://my-env tests/k6/smoke.js
import { check } from 'k6';
import { publishOrder, waitUntilConsumed, warmUp } from './lib.js';

export const options = {
  vus: 1,
  iterations: 5,
  thresholds: {
    checks: ['rate==1.0'],                        // every check must pass
    'http_req_duration{name:POST /orders,scenario:default}': ['p(95)<1000'],
    http_req_failed: ['rate==0'],
  },
};

export function setup() {
  warmUp();
}

export default function () {
  const id = publishOrder(`smoke-${__ITER}`, 10 + __ITER);
  if (!id) return;
  check(id, { 'consume: event received by the app': (x) => waitUntilConsumed(x) });
}
