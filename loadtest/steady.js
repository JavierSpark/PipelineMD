// Steady scenario: a constant rate of POST /events batches with a smaller
// constant rate of GET /stats reads. Rates are per second.
//
//   make loadtest-steady                     # defaults below
//   make loadtest-steady K6_ARGS="-e RATE=40 -e BATCH=100 -e DURATION=2m"
import { postBatch, getStats, trendStats } from './lib.js';

const RATE = Number(__ENV.RATE || 20);          // batches per second
const READ_RATE = Number(__ENV.READ_RATE || 10); // stats requests per second
const DURATION = __ENV.DURATION || '60s';

export const options = {
  scenarios: {
    writes: {
      executor: 'constant-arrival-rate',
      rate: RATE, timeUnit: '1s', duration: DURATION,
      preAllocatedVUs: 20, maxVUs: 200, exec: 'write',
    },
    reads: {
      executor: 'constant-arrival-rate',
      rate: READ_RATE, timeUnit: '1s', duration: DURATION,
      preAllocatedVUs: 5, maxVUs: 50, exec: 'read',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    'http_req_duration{name:POST /events}': ['p(99)<1000'],
    'http_req_duration{name:GET /stats/users/{id}}': ['p(99)<500'],
  },
  summaryTrendStats: trendStats,
};

export function write() { postBatch(); }
export function read() { getStats(); }
