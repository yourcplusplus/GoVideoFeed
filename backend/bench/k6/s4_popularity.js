// S4: /feed/listByPopularity. With an empty hot ZSET this exercises the DB fallback.
import { check } from 'k6';
import { baseOptions, post } from './lib.js';

export const options = baseOptions(300, '60s', {
  thresholds: { http_req_failed: ['rate<0.01'] },
});

export default function () {
  const res = post('/feed/listByPopularity', { limit: 10 });
  check(res, { 'status 200': (r) => r.status === 200 });
}
