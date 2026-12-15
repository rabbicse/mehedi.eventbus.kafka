// Load test: ramps virtual users up, holds, and ramps down while publishing orders.
// At the end it checks that every event the API accepted was also consumed (no loss).
//   k6 run tests/k6/load.js
//   k6 run -e BASE_URL=http://127.0.0.1:8080 -e PEAK_VUS=100 tests/k6/load.js
import { sleep } from 'k6';
import { Counter } from 'k6/metrics';
import { publishOrder, getStats, warmUp } from './lib.js';

const PEAK = Number(__ENV.PEAK_VUS || 50);
const published = new Counter('orders_published');

export const options = {
  teardownTimeout: '90s',
  scenarios: {
    publish: {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: '30s', target: PEAK },        // ramp up
        { duration: '1m', target: PEAK },         // hold
        { duration: '15s', target: 0 },           // ramp down
      ],
      gracefulRampDown: '10s',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],               // under 1% errors
    'http_req_duration{name:POST /orders,scenario:publish}': ['p(95)<500', 'p(99)<1500'],
    checks: ['rate>0.99'],
  },
};

export function setup() {
  warmUp();
  return getStats();                              // baseline, in case the API already handled traffic
}

export default function () {
  if (publishOrder(`load-${__VU}`, (__ITER % 100) + 1)) published.add(1);
  sleep(0.1);
}

export function teardown(before) {
  // Give the consumer a moment to drain, then compare published vs received.
  let after = getStats();
  for (let i = 0; i < 60 && after.received - before.received < after.published - before.published; i++) {
    sleep(1);
    after = getStats();
  }
  const sent = after.published - before.published;
  const got = after.received - before.received;
  console.log(`published=${sent} consumed=${got}`);
  if (got < sent) throw new Error(`Lost events: published ${sent}, consumed ${got}`);
}
