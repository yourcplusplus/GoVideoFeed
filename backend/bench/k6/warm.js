// 10s cache warm-up. The endpoint is selected with WARM_ENDPOINT.
import { check } from 'k6';
import { baseOptions, pickToken, post } from './lib.js';

export const options = baseOptions(300, '10s');
const endpoint = __ENV.WARM_ENDPOINT || 'latest';

export default function () {
  let res;
  if (endpoint === 'following') {
    res = post('/feed/listByFollowing', { limit: 10 }, pickToken().token);
  } else if (endpoint === 'popularity') {
    res = post('/feed/listByPopularity', { limit: 10 });
  } else {
    res = post('/feed/listLatest', { limit: 10 });
  }
  check(res, { 'status 200': (r) => r.status === 200 });
}
