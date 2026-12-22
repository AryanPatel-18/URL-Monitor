import http from 'k6/http';
import { check } from 'k6';
import {
  API_BASE_URL,
  MOCK_TARGET_URL,
  authHeaders,
  buildEndpointDto,
  createMonitor,
  deleteMonitor,
  loginOrReuseToken,
  safeJson,
} from './lib/common.js';

const CRUD_RATE = Number(__ENV.API_CRUD_RATE || 8);
const CRUD_DURATION = __ENV.API_CRUD_DURATION || '60s';

export const options = {
  scenarios: {
    api_crud_steady: {
      executor: 'constant-arrival-rate',
      rate: CRUD_RATE,
      timeUnit: '1s',
      duration: CRUD_DURATION,
      preAllocatedVUs: 16,
      maxVUs: 48,
    },
  },
  thresholds: {
    http_req_duration: ['p(95)<300'],
    http_req_failed: ['rate<0.01'],
    checks: ['rate>0.99'],
  },
};

export function setup() {
  const token = loginOrReuseToken();
  const listRes = http.get(`${API_BASE_URL}/api/v1/monitors`, {
    headers: authHeaders(token),
    tags: { name: 'setup_list_monitors' },
  });
  check(listRes, {
    'setup list monitors 200': (r) => r.status === 200,
  });
  return { token };
}

export default function (data) {
  const token = data.token;
  const suffix = `${__VU}-${__ITER}-${Date.now()}`;
  const endpoints = [
    buildEndpointDto(0, { name: 'ep-0', path: '/ok/crud-0', intervalSeconds: 300 }),
    buildEndpointDto(1, { name: 'ep-1', path: '/ok/crud-1', intervalSeconds: 300 }),
  ];

  const created = createMonitor(
    token,
    `k6-crud-${suffix}`,
    MOCK_TARGET_URL,
    endpoints,
    { name: 'crud_create_monitor' }
  );
  if (!created || !created.id) {
    return;
  }

  const monitorId = created.id;
  const reqId = Array.isArray(created.endpoints) && created.endpoints.length > 0
    ? created.endpoints[0].id
    : null;

  const listRes = http.get(`${API_BASE_URL}/api/v1/monitors`, {
    headers: authHeaders(token),
    tags: { name: 'crud_list_monitors' },
  });
  check(listRes, {
    'list monitors 200': (r) => r.status === 200 && Array.isArray(safeJson(r)),
  });

  const getRes = http.get(`${API_BASE_URL}/api/v1/monitors/${monitorId}`, {
    headers: authHeaders(token),
    tags: { name: 'crud_get_monitor' },
  });
  check(getRes, {
    'get monitor 200': (r) => r.status === 200 && r.json('id') === monitorId,
  });

  const updatePayload = {
    name: `k6-crud-updated-${suffix}`,
    url: MOCK_TARGET_URL,
    isActive: true,
    endpoints: reqId
      ? [{ id: reqId, path: '/ok/crud-0-updated', timeoutMs: 4000 }]
      : undefined,
  };
  const putRes = http.put(
    `${API_BASE_URL}/api/v1/monitors/${monitorId}`,
    JSON.stringify(updatePayload),
    {
      headers: authHeaders(token),
      tags: { name: 'crud_update_monitor' },
    }
  );
  check(putRes, {
    'update monitor 200': (r) => r.status === 200,
  });

  const incidentsRes = http.get(
    `${API_BASE_URL}/api/v1/monitors/${monitorId}/incidents?size=20`,
    {
      headers: authHeaders(token),
      tags: { name: 'crud_list_incidents' },
    }
  );
  check(incidentsRes, {
    'list monitor incidents 200': (r) => r.status === 200 && Array.isArray(r.json('items')),
  });

  if (reqId) {
    const resultsRes = http.get(
      `${API_BASE_URL}/api/v1/monitors/${monitorId}/requests/${reqId}/results?size=20`,
      {
        headers: authHeaders(token),
        tags: { name: 'crud_list_results' },
      }
    );
    check(resultsRes, {
      'list request results 200': (r) => r.status === 200 && Array.isArray(r.json('items')),
    });
  }

  const delRes = deleteMonitor(token, monitorId, { name: 'crud_delete_monitor' });
  check(delRes, {
    'delete monitor 204': (r) => r.status === 204,
  });
}
