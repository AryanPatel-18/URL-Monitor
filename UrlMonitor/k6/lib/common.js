import http from 'k6/http';
import { check, fail } from 'k6';

export const API_BASE_URL = (__ENV.API_BASE_URL || 'http://localhost:8080').replace(/\/+$/, '');
export const PROMETHEUS_URL = (__ENV.PROMETHEUS_URL || 'http://localhost:9090').replace(/\/+$/, '');
export const MOCK_TARGET_URL = (__ENV.MOCK_TARGET_URL || 'http://mock-target:8089').replace(/\/+$/, '');

export function authHeaders(token, extra = {}) {
  return Object.assign(
    {
      Authorization: `Bearer ${token}`,
      'Content-Type': 'application/json',
    },
    extra
  );
}

export function loginOrReuseToken() {
  const presetToken = (__ENV.K6_ACCESS_TOKEN || '').trim();
  if (presetToken.length > 0) {
    return presetToken;
  }

  const email = (__ENV.K6_EMAIL || '').trim();
  const password = __ENV.K6_PASSWORD || '';
  if (!email || !password) {
    fail('Provide K6_ACCESS_TOKEN or K6_EMAIL + K6_PASSWORD environment variables (use k6/run-loadtests.ps1 on Windows).');
  }

  const res = http.post(
    `${API_BASE_URL}/api/v1/auth/login`,
    JSON.stringify({ email, password }),
    {
      headers: { 'Content-Type': 'application/json' },
      tags: { name: 'auth_login' },
    }
  );

  const ok = check(res, {
    'auth login status 200': (r) => r.status === 200,
    'auth login returns accessToken': (r) => {
      const body = safeJson(r);
      return body !== null && typeof body.accessToken === 'string' && body.accessToken.length > 0;
    },
  });

  if (!ok) {
    fail(`Auth login failed: status=${res.status} body=${res.body}`);
  }

  return res.json('accessToken');
}

export function buildEndpointDto(index, opts = {}) {
  return {
    name: opts.name || `ep-${index}`,
    path: opts.path || `/ok/ep-${index}`,
    requestMethod: opts.requestMethod || 'GET',
    intervalSeconds: opts.intervalSeconds || 60,
    timeoutMs: opts.timeoutMs || 5000,
    expectedStatusCode: opts.expectedStatusCode || 200,
    failureThreshold: opts.failureThreshold || 1,
    recoveryThreshold: opts.recoveryThreshold || 1,
    isActive: opts.isActive !== undefined ? opts.isActive : true,
  };
}

export function buildCreateMonitorPayload(name, targetUrl, endpoints) {
  return {
    name,
    url: targetUrl || MOCK_TARGET_URL,
    isActive: true,
    endpoints,
  };
}

export function createMonitor(token, name, targetUrl, endpoints, tags = { name: 'create_monitor' }) {
  const payload = buildCreateMonitorPayload(name, targetUrl, endpoints);
  const res = http.post(
    `${API_BASE_URL}/api/v1/monitors`,
    JSON.stringify(payload),
    {
      headers: authHeaders(token),
      tags,
    }
  );

  const ok = check(res, {
    'create monitor status 201': (r) => r.status === 201,
    'create monitor returns id': (r) => {
      const body = safeJson(r);
      return body !== null && typeof body.id === 'string' && body.id.length > 0;
    },
  });

  if (!ok) {
    return null;
  }
  return res.json();
}

export function deleteMonitor(token, monitorId, tags = { name: 'delete_monitor' }) {
  return http.del(
    `${API_BASE_URL}/api/v1/monitors/${monitorId}`,
    null,
    {
      headers: authHeaders(token),
      tags,
    }
  );
}

export function safeCleanup(token, monitorIds) {
  if (!token || !Array.isArray(monitorIds) || monitorIds.length === 0) {
    return;
  }
  const seen = {};
  let deleted = 0;
  let failed = 0;
  for (let i = 0; i < monitorIds.length; i += 1) {
    const id = monitorIds[i];
    if (!id || seen[id]) {
      continue;
    }
    seen[id] = true;
    const res = deleteMonitor(token, id, { name: 'teardown_delete_monitor' });
    if (res.status === 204 || res.status === 404) {
      deleted += 1;
    } else {
      failed += 1;
      console.error(`Teardown failed to delete monitor ${id}: status=${res.status}`);
    }
  }
  console.log(`Teardown cleanup complete: deleted=${deleted}, failed=${failed}`);
}

export function queryPrometheusScalar(promql) {
  const url = `${PROMETHEUS_URL}/api/v1/query?query=${encodeURIComponent(promql)}`;
  const res = http.get(url, {
    tags: { name: 'prometheus_query' },
  });

  if (res.status !== 200) {
    return null;
  }

  const body = safeJson(res);
  if (!body || body.status !== 'success' || !body.data || !Array.isArray(body.data.result)) {
    return null;
  }
  if (body.data.result.length === 0) {
    return null;
  }

  const valuePair = body.data.result[0].value;
  if (!Array.isArray(valuePair) || valuePair.length < 2) {
    return null;
  }

  const parsed = Number(valuePair[1]);
  return Number.isFinite(parsed) ? parsed : null;
}

export function safeJson(res) {
  try {
    return res.json();
  } catch (_err) {
    return null;
  }
}
