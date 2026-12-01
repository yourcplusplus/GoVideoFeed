// S3: /feed/listByFollowing with 100 pre-generated tokens.
import { check } from 'k6';
import { baseOptions, pickToken, post } from './lib.js';

export const options = baseOptions(300, '60s', {
  thresholds: { http_req_failed: ['rate<0.01'] },
});

export default function () {
  const token = pickToken();
  const res = post('/feed/listByFollowing', { limit: 10 }, token.token);
  check(res, { 'status 200': (r) => r.status === 200 });
}
