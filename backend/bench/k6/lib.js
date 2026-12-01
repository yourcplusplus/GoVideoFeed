import { SharedArray } from 'k6/data';
import http from 'k6/http';

export const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:8080';

// tokens.txt: <account_id>,<username>,<jwt> per line, written by bench/seed.
const tokenPath = __ENV.TOKENS || '../tokens.txt';
export const tokens = new SharedArray('tokens', function () {
  return open(tokenPath)
    .split('\n')
    .filter((line) => line.trim() !== '')
    .map((line) => {
      const parts = line.split(',');
      return { id: Number(parts[0]), username: parts[1], token: parts[2] };
    });
});

export function post(path, body, token) {
  const headers = { 'Content-Type': 'application/json' };
  if (token) {
    headers['Authorization'] = `Bearer ${token}`;
  }
  return http.post(`${BASE_URL}${path}`, JSON.stringify(body), {
    headers,
    tags: { name: path },
  });
}

// Spread across all accounts even when constant-arrival-rate keeps only a few VUs alive.
export function pickToken() {
  return tokens[((__VU - 1) * 31 + __ITER * 17) % tokens.length];
}

export function baseOptions(rate, duration, extra) {
  const opts = {
    scenarios: {
      default: {
        executor: 'constant-arrival-rate',
        rate: rate,
        timeUnit: '1s',
        duration: duration,
        preAllocatedVUs: 100,
        maxVUs: 500,
      },
    },
    discardResponseBodies: true,
    summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
    thresholds: {},
  };
  return Object.assign(opts, extra || {});
}
