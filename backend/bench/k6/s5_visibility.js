// S5: publish -> visible in the follower's /feed/listByFollowing.
// 20 parallel tracks: each track pre-warms follower cache, publishes as a
// followed author, then polls once per second until the new video appears.
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';
import { post, tokens } from './lib.js';

const visibility = new Trend('visibility_ms', true);
const visibilityFail = new Counter('visibility_fail');

const runID = __ENV.RUN_ID || String(Date.now());
const maxPolls = Number(__ENV.MAX_POLL_SECONDS || 90);
const byId = {};
for (const t of tokens) {
  byId[t.id] = t;
}

export const options = {
  scenarios: {
    s5: {
      executor: 'per-vu-iterations',
      vus: 20,
      iterations: 1,
      maxDuration: `${maxPolls + 60}s`,
    },
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'max'],
  thresholds: {
    visibility_fail: ['count==0'],
    visibility_ms: ['p(95)<60000'],
  },
};

export default function () {
  const follower = tokens[(__VU - 1) % tokens.length];
  // seed makes user u follow u+7 (mod 100), so this author is followed.
  const publisherID = ((follower.id - 1 + 7) % tokens.length) + 1;
  const publisher = byId[publisherID];
  if (!publisher) {
    visibilityFail.add(1);
    console.log(JSON.stringify({ vu: __VU, error: 'publisher token missing' }));
    return;
  }

  // Warm the follower's following-feed cache, so visibility is bounded by TTL.
  const warm = post('/feed/listByFollowing', { limit: 30 }, follower.token);
  check(warm, { 'warm status 200': (r) => r.status === 200 });

  const title = `s5-${runID}-vu${__VU}`;
  const pub = post(
    '/video/publish',
    {
      title: title,
      description: 'S5 visibility probe',
      play_url: `https://bench.local/s5/${runID}-${__VU}.mp4`,
      cover_url: `https://bench.local/s5/${runID}-${__VU}.jpg`,
    },
    publisher.token,
  );
  if (pub.status !== 200) {
    visibilityFail.add(1);
    console.log(JSON.stringify({ vu: __VU, error: `publish ${pub.status}`, body: pub.body }));
    return;
  }
  const videoID = pub.json('id');
  const start = Date.now();

  for (let i = 0; i < maxPolls; i++) {
    sleep(1);
    const res = post('/feed/listByFollowing', { limit: 30 }, follower.token);
    if (res.status !== 200) {
      continue;
    }
    const list = res.json('video_list') || [];
    if (list.some((v) => v.id === videoID)) {
      const elapsed = Date.now() - start;
      visibility.add(elapsed);
      console.log(
        JSON.stringify({
          vu: __VU,
          follower_id: follower.id,
          publisher_id: publisher.id,
          video_id: videoID,
          visible_ms: elapsed,
        }),
      );
      return;
    }
  }

  visibilityFail.add(1);
  console.log(
    JSON.stringify({ vu: __VU, follower_id: follower.id, video_id: videoID, visible_ms: -1 }),
  );
}
