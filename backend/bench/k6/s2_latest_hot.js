// S2: hot-cache /feed/listLatest. The runner warms for 10s before measuring.
import { check } from 'k6';
import { baseOptions, post } from './lib.js';

export const options = baseOptions(300, '60s', {
  thresholds: { http_req_failed: ['rate<0.01'] },
});

export default function () {
  const res = post('/feed/listLatest', { limit: 10 });
  check(res, { 'status 200': (r) => r.status === 200 });
}
