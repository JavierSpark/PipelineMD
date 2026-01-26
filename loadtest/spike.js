// Spike scenario: a base rate of POST /events batches, a short burst at
// SPIKE_MULT times that rate, then back to base. Reads stay constant.
//
//   make loadtest-spike
//   make loadtest-spike K6_ARGS="-e RATE=10 -e SPIKE_MULT=8"
import { postBatch, getStats, trendStats } from './lib.js';

const RATE = Number(__ENV.RATE || 10);
const SPIKE_MULT = Number(__ENV.SPIKE_MULT || 6);
const READ_RATE = Number(__ENV.READ_RATE || 10);
const BASE = __ENV.BASE || '20s';
const SPIKE = __ENV.SPIKE || '20s';
const RAMP = '5s';

// Reads run for as long as the write stages add up to.
function seconds(d) {
  const m = /^(\d+(?:\.\d+)?)(ms|s|m|h)$/.exec(d);
  if (!m) throw new Error(`unsupported duration ${d}; use e.g. 30s or 2m`);
  return Number(m[1]) * { ms: 0.001, s: 1, m: 60, h: 3600 }[m[2]];
}
const TOTAL = `${2 * seconds(BASE) + 2 * seconds(RAMP) + seconds(SPIKE)}s`;

export const options = {
  scenarios: {
    writes: {
      executor: 'ramping-arrival-rate',
      startRate: RATE, timeUnit: '1s',
      preAllocatedVUs: 20, maxVUs: 400, exec: 'write',
      stages: [
        { target: RATE, duration: BASE },
        { target: RATE * SPIKE_MULT, duration: RAMP },
        { target: RATE * SPIKE_MULT, duration: SPIKE },
        { target: RATE, duration: RAMP },
        { target: RATE, duration: BASE },
      ],
    },
    reads: {
      executor: 'constant-arrival-rate',
      rate: READ_RATE, timeUnit: '1s', duration: TOTAL,
      preAllocatedVUs: 5, maxVUs: 50, exec: 'read',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    'http_req_duration{name:POST /events}': ['p(99)<2000'],
    'http_req_duration{name:GET /stats/users/{id}}': ['p(99)<500'],
  },
  summaryTrendStats: trendStats,
};

export function write() { postBatch(); }
export function read() { getStats(); }
