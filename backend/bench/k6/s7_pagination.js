// S7: pagination correctness over /feed/listLatest. 100 pages x limit 10.
import { check } from 'k6';
import { post } from './lib.js';

export const options = {
  scenarios: {
    s7: { executor: 'shared-iterations', vus: 1, iterations: 1, maxDuration: '180s' },
  },
};

export default function () {
  const seen = new Set();
  let pages = 0;
  let duplicates = 0;
  let total = 0;
  let cursor = 0;
  let hasMore = true;

  while (hasMore && pages < 100) {
    const body = { limit: 10 };
    if (cursor > 0) {
      body.latest_time = cursor;
    }
    const res = post('/feed/listLatest', body);
    if (res.status !== 200) {
      console.log(JSON.stringify({ error: `status ${res.status}`, page: pages + 1 }));
      break;
    }
    const data = res.json();
    const list = data.video_list || [];
    for (const v of list) {
      total++;
      if (seen.has(v.id)) {
        duplicates++;
      } else {
        seen.add(v.id);
      }
    }
    pages++;
    hasMore = data.has_more;
    cursor = data.next_time;
    if (list.length === 0) {
      break;
    }
  }

  const summary = { pages: pages, total: total, unique: seen.size, duplicates: duplicates, has_more: hasMore };
  console.log(JSON.stringify(summary));
  check(summary, {
    'no duplicates': (s) => s.duplicates === 0,
    'covers 1000 videos': (s) => s.unique === 1000,
  });
}
