import http from 'k6/http';
import { check, fail } from 'k6';
import {
  API_BASE_URL,
  MOCK_TARGET_URL,
  authHeaders,
  buildEndpointDto,
  createMonitor,
  loginOrReuseToken,
  safeCleanup,
  safeJson,
} from './lib/common.js';

const KEEP_MONITORS = (__ENV.KEEP_MONITORS || 'false').toLowerCase() === 'true';
const TEST_ALL_MONITORS = Number(__ENV.TEST_ALL_MONITORS || 2);
const ENDPOINTS_PER_MONITOR = Number(__ENV.TEST_ALL_ENDPOINTS || 20);
const TEST_ALL_RATE = Number(__ENV.TEST_ALL_RATE || 4);
const TEST_ALL_DURATION = __ENV.TEST_ALL_DURATION || '30s';

export const options = {
  scenarios: {
    test_all_burst: {
      executor: 'constant-arrival-rate',
      rate: TEST_ALL_RATE,
      timeUnit: '1s',
      duration: TEST_ALL_DURATION,
      preAllocatedVUs: 8,
      maxVUs: 24,
    },
  },
  thresholds: {
    http_req_duration: ['p(95)<5000'],
    http_req_failed: ['rate<0.01'],
    checks: ['rate>0.99'],
  },
};

export function setup() {
  const token = loginOrReuseToken();
  const monitors = [];
  const monitorIds = [];

  for (let m = 0; m < TEST_ALL_MONITORS; m += 1) {
    const endpoints = [];
    for (let e = 0; e < ENDPOINTS_PER_MONITOR; e += 1) {
      endpoints.push(
        buildEndpointDto(e, {
          name: `burst-ep-${e}`,
          path: `/ok/burst-${m}-${e}`,
          // Long interval prevents background scheduler interference with M-1 zero-persistence check
          intervalSeconds: 3600,
          timeoutMs: 5000,
          expectedStatusCode: 200,
        })
      );
    }

    const created = createMonitor(
      token,
      `k6-test-all-${m}-${Date.now()}`,
      MOCK_TARGET_URL,
      endpoints,
      { name: 'test_all_seed_monitor' }
    );
    if (!created || !created.id || !Array.isArray(created.endpoints) || created.endpoints.length !== ENDPOINTS_PER_MONITOR) {
      safeCleanup(token, monitorIds);
      fail(`Failed to seed 20-endpoint monitor ${m} for test-all-burst`);
    }

    monitorIds.push(created.id);
    monitors.push({
      monitorId: created.id,
      requestIds: created.endpoints.map((ep) => ep.id),
    });
  }

  return { token, monitors, monitorIds };
}

export default function (data) {
  const target = data.monitors[__ITER % data.monitors.length];
  const res = http.post(
    `${API_BASE_URL}/api/v1/monitors/${target.monitorId}/test-all`,
    null,
    {
      headers: authHeaders(data.token),
      tags: { name: 'test_all_burst' },
    }
  );

  check(res, {
    'test-all status 200': (r) => r.status === 200,
    'test-all totalEndpoints == 20': (r) => {
      const body = safeJson(r);
      return body !== null && body.totalEndpoints === ENDPOINTS_PER_MONITOR;
    },
    'test-all passedCount == 20': (r) => {
      const body = safeJson(r);
      return body !== null && body.passedCount === ENDPOINTS_PER_MONITOR;
    },
    'test-all failedCount == 0': (r) => {
      const body = safeJson(r);
      return body !== null && body.failedCount === 0;
    },
  });
}

export function teardown(data) {
  if (!data || !data.token) {
    return;
  }

  if (Array.isArray(data.monitors)) {
    for (let i = 0; i < data.monitors.length; i += 1) {
      const m = data.monitors[i];
      if (!m || !Array.isArray(m.requestIds) || m.requestIds.length === 0) {
        continue;
      }
      const reqId = m.requestIds[0];
      const res = http.get(
        `${API_BASE_URL}/api/v1/monitors/${m.monitorId}/requests/${reqId}/results?size=5`,
        {
          headers: authHeaders(data.token),
          tags: { name: 'teardown_verify_zero_persistence' },
        }
      );
      const zeroPersisted = check(res, {
        'M-1 zero persistence (totalElements === 0)': (r) => {
          const body = safeJson(r);
          return r.status === 200 && body !== null && body.totalElements === 0;
        },
      });
      if (!zeroPersisted) {
        console.error(`M-1 violation on monitor ${m.monitorId}: status=${res.status} body=${res.body}`);
      }
    }
  }

  if (!KEEP_MONITORS && Array.isArray(data.monitorIds)) {
    safeCleanup(data.token, data.monitorIds);
  }
}
