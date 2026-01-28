// Shared helpers for the k6 scenarios. Events are schema-valid playback
// events spread over a fixed user population so the read scenario can ask for
// users that have data.
import http from 'k6/http';
import { check } from 'k6';

export const INGEST = __ENV.INGEST_URL || 'http://ingest:8080';
export const CONSUMER = __ENV.CONSUMER_URL || 'http://consumer:8081';
export const USERS = Number(__ENV.USERS || 1000);
export const CONTENTS = Number(__ENV.CONTENTS || 100);
export const BATCH = Number(__ENV.BATCH || 50);
export const DUP_PCT = Number(__ENV.DUP_PCT || 0);
export const READ_WINDOW_H = Number(__ENV.READ_WINDOW || 1); // hours of stats per GET

const TYPES = ['play', 'heartbeat', 'heartbeat', 'heartbeat', 'pause', 'stop'];

function randInt(n) {
  return Math.floor(Math.random() * n);
}

export function makeEvent() {
  return {
    event_id: crypto.randomUUID(),
    user_id: `u-${randInt(USERS)}`,
    content_id: `c-${randInt(CONTENTS)}`,
    type: TYPES[randInt(TYPES.length)],
    position_ms: randInt(7200000),
    ts: new Date().toISOString(),
  };
}

// Events this VU sent recently, so duplicates can land in later requests and
// reach the Redis dedup instead of being collapsed inside one batch. The ring
// is large so repeats reach back minutes, long enough to outlive dedup keys
// that an eviction fault has shortened.
const RECENT_MAX = Number(__ENV.RECENT_MAX || 20000);
const recent = [];

export function makeBatch(n) {
  const out = [];
  for (let i = 0; i < n; i++) {
    if (DUP_PCT > 0 && recent.length > 0 && Math.random() * 100 < DUP_PCT) {
      out.push(recent[randInt(recent.length)]);
    } else {
      const ev = makeEvent();
      out.push(ev);
      if (recent.length < RECENT_MAX) {
        recent.push(ev);
      } else {
        recent[randInt(RECENT_MAX)] = ev;
      }
    }
  }
  return out;
}

export function postBatch() {
  const res = http.post(`${INGEST}/events`, JSON.stringify(makeBatch(BATCH)), {
    headers: { 'Content-Type': 'application/json' },
    tags: { name: 'POST /events' },
  });
  check(res, { 'ingest 202': (r) => r.status === 202 });
  return res;
}

export function getStats() {
  const to = new Date();
  const from = new Date(to.getTime() - READ_WINDOW_H * 60 * 60 * 1000);
  const url = `${CONSUMER}/stats/users/u-${randInt(USERS)}?from=${from.toISOString()}&to=${to.toISOString()}`;
  const res = http.get(url, { tags: { name: 'GET /stats/users/{id}' } });
  check(res, { 'stats 200': (r) => r.status === 200 });
  return res;
}

export const trendStats = ['avg', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'];
