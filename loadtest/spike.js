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

export const options = {
  scenarios: {
    writes: {
      executor: 'ramping-arrival-rate',
      startRate: RATE, timeUnit: '1s',
      preAllocatedVUs: 20, maxVUs: 400, exec: 'write',
      stages: [
        { target: RATE, duration: BASE },
        { target: RATE * SPIKE_MULT, duration: '5s' },
        { target: RATE * SPIKE_MULT, duration: SPIKE },
        { target: RATE, duration: '5s' },
        { target: RATE, duration: BASE },
      ],
    },
    reads: {
      executor: 'constant-arrival-rate',
      rate: READ_RATE, timeUnit: '1s', duration: '70s',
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
