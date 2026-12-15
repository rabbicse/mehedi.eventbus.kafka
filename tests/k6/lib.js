import http from 'k6/http';
import { check, sleep } from 'k6';

export const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:8080';
const JSON_HEADERS = { headers: { 'Content-Type': 'application/json' } };

/** POST /orders: publishes one OrderCreatedIntegrationEvent to Kafka. Returns the event id or null. */
export function publishOrder(customerId, amount) {
  const res = http.post(`${BASE_URL}/orders`, JSON.stringify({ customerId, amount }), {
    ...JSON_HEADERS,
    tags: { name: 'POST /orders' },
  });
  const ok = check(res, { 'publish: 202 Accepted': (r) => r.status === 202 });
  return ok ? res.json('id') : null;
}

/** Polls GET /orders/{id} until the app's own consumer has received the event. */
export function waitUntilConsumed(id, timeoutSeconds = 20) {
  const deadline = Date.now() + timeoutSeconds * 1000;
  while (Date.now() < deadline) {
    // 404 just means "not consumed yet", so it does not count as a failed request.
    const res = http.get(`${BASE_URL}/orders/${id}`, {
      tags: { name: 'GET /orders/{id}' },
      responseCallback: http.expectedStatuses(200, 404),
    });
    if (res.status === 200) return true;
    sleep(0.2);
  }
  return false;
}

/** Fails fast if the API is down, then publishes one event so topic creation is not measured. */
export function warmUp() {
  const res = http.get(`${BASE_URL}/health`);
  if (res.status !== 200) throw new Error(`API not healthy at ${BASE_URL}: ${res.status}`);
  const id = publishOrder('warm-up', 1);
  if (!id || !waitUntilConsumed(id, 60)) throw new Error('Warm-up event was not published and consumed');
}

export function getStats() {
  return http.get(`${BASE_URL}/stats`, { tags: { name: 'GET /stats' } }).json();
}
