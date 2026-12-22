import http from 'k6/http';
import { check, fail, sleep } from 'k6';
import { Gauge, Rate, Trend } from 'k6/metrics';
import {
  API_BASE_URL,
  MOCK_TARGET_URL,
  authHeaders,
  buildEndpointDto,
  createMonitor,
  loginOrReuseToken,
  queryPrometheusScalar,
  safeCleanup,
  safeJson,
} from './lib/common.js';

const STRESS = (__ENV.STRESS || 'false').toLowerCase() === 'true';
const KEEP_MONITORS = (__ENV.KEEP_MONITORS || 'false').toLowerCase() === 'true';
const BASELINE_MONITORS = Number(__ENV.BASELINE_MONITORS || 50);
const STRESS_MONITORS = Number(__ENV.STRESS_MONITORS || 150);
const ENDPOINTS_PER_MONITOR = Number(__ENV.ENDPOINTS_PER_MONITOR || 20);
const INTERVAL_SECONDS = Number(__ENV.INTERVAL_SECONDS || 60);
const STAGGER_WINDOW_SECONDS = Number(__ENV.STAGGER_WINDOW_SECONDS || 60);
const POST_SEED_SETTLE_SECONDS = Number(__ENV.POST_SEED_SETTLE_SECONDS || 10);
const E2E_DURATION = __ENV.E2E_DURATION || '150s';
const PROBE_TIMEOUT_SECONDS = Number(__ENV.PROBE_TIMEOUT_SECONDS || 95);

const e2eResultLagMs = new Trend('e2e_result_lag_ms', true);
const schedulerTickLagP95Ms = new Trend('scheduler_tick_lag_p95_ms', true);
const incidentProbeSuccess = new Rate('incident_probe_success');
const outboxBacklogGauge = new Gauge('outbox_backlog');
const hikariPendingGauge = new Gauge('hikari_connections_pending');
const kafkaConsumerLagGauge = new Gauge('kafka_consumer_lag_max');

export const options = {
  setupTimeout: '480s',
  teardownTimeout: '180s',
  scenarios: {
    steady_result_polling: {
      executor: 'constant-arrival-rate',
      exec: 'pollResults',
      rate: Number(__ENV.E2E_POLL_RATE || 2),
      timeUnit: '1s',
      duration: E2E_DURATION,
      preAllocatedVUs: 6,
      maxVUs: 16,
    },
    outage_recovery_probe: {
      executor: 'per-vu-iterations',
      exec: 'probeOutageRecovery',
      vus: 1,
      iterations: 1,
      startTime: '5s',
      maxDuration: '210s',
    },
    prometheus_slo_sampler: {
      executor: 'constant-arrival-rate',
      exec: 'samplePrometheus',
      rate: 1,
      timeUnit: '15s',
      duration: E2E_DURATION,
      preAllocatedVUs: 1,
      maxVUs: 2,
    },
  },
  thresholds: {
    e2e_result_lag_ms: ['p(95)<2000'],
    scheduler_tick_lag_p95_ms: ['p(95)<250'],
    incident_probe_success: ['rate==1'],
    http_req_failed: ['rate<0.01'],
    checks: ['rate>0.99'],
  },
};

export function setup() {
  const token = loginOrReuseToken();
  const targetMonitors = STRESS ? STRESS_MONITORS : BASELINE_MONITORS;
  const totalRequests = targetMonitors * ENDPOINTS_PER_MONITOR;
  const paceSeconds = targetMonitors > 1
    ? Math.max(0.05, STAGGER_WINDOW_SECONDS / targetMonitors)
    : 0;

  console.log(
    `Seeding ${targetMonitors} monitors x ${ENDPOINTS_PER_MONITOR} endpoints = ${totalRequests} active requests ` +
    `(interval=${INTERVAL_SECONDS}s, stress=${STRESS}, stagger=${STAGGER_WINDOW_SECONDS}s, pace=${paceSeconds.toFixed(2)}s/monitor)`
  );

  const monitors = [];
  const monitorIds = [];

  for (let m = 0; m < targetMonitors; m += 1) {
    const endpoints = [];
    for (let e = 0; e < ENDPOINTS_PER_MONITOR; e += 1) {
      endpoints.push(
        buildEndpointDto(e, {
          name: `ep-${e}`,
          path: `/ok/m${m}-e${e}`,
          intervalSeconds: INTERVAL_SECONDS,
          timeoutMs: 5000,
          expectedStatusCode: 200,
          failureThreshold: 1,
          recoveryThreshold: 1,
        })
      );
    }

    const created = createMonitor(
      token,
      `k6-e2e-${m}-${Date.now()}`,
      MOCK_TARGET_URL,
      endpoints,
      { name: 'e2e_seed_monitor' }
    );

    if (!created || !created.id || !Array.isArray(created.endpoints) || created.endpoints.length === 0) {
      safeCleanup(token, monitorIds);
      fail(`Failed seeding monitor index ${m}`);
    }

    monitorIds.push(created.id);
    monitors.push({
      monitorId: created.id,
      requestIds: created.endpoints.map((ep) => ep.id),
    });

    if (m < targetMonitors - 1 && paceSeconds > 0) {
      sleep(paceSeconds);
    }
  }

  if (POST_SEED_SETTLE_SECONDS > 0) {
    console.log(`Waiting ${POST_SEED_SETTLE_SECONDS}s for outbox/scheduler propagation...`);
    sleep(POST_SEED_SETTLE_SECONDS);
  }

  return {
    token,
    monitors,
    monitorIds,
    probeMonitorId: monitors[0].monitorId,
    probeRequestId: monitors[0].requestIds[0],
  };
}

export function pollResults(data) {
  if (!data || !Array.isArray(data.monitors) || data.monitors.length === 0) {
    return;
  }

  const idx = (__VU + __ITER) % data.monitors.length;
  const target = data.monitors[idx];
  const reqId = target.requestIds[__ITER % target.requestIds.length];

  const res = http.get(
    `${API_BASE_URL}/api/v1/monitors/${target.monitorId}/requests/${reqId}/results?size=50`,
    {
      headers: authHeaders(data.token),
      tags: { name: 'e2e_poll_results' },
    }
  );

  const ok = check(res, {
    'e2e poll results 200': (r) => r.status === 200,
    'e2e poll results has items': (r) => {
      const body = safeJson(r);
      return body !== null && Array.isArray(body.items);
    },
  });

  if (!ok) {
    return;
  }

  const items = res.json('items');
  for (let i = 0; i < items.length; i += 1) {
    const item = items[i];
    if (item && item.checkedAt && item.completedAt) {
      const checkedMs = Date.parse(item.checkedAt);
      const completedMs = Date.parse(item.completedAt);
      if (Number.isFinite(checkedMs) && Number.isFinite(completedMs)) {
        e2eResultLagMs.add(Math.max(0, completedMs - checkedMs));
      }
    }
  }
}

export function probeOutageRecovery(data) {
  const token = data.token;
  const monitorId = data.probeMonitorId;
  const requestId = data.probeRequestId;

  const failPut = http.put(
    `${API_BASE_URL}/api/v1/monitors/${monitorId}`,
    JSON.stringify({
      endpoints: [
        {
          id: requestId,
          path: '/fail/probe',
          expectedStatusCode: 200,
          failureThreshold: 1,
          recoveryThreshold: 1,
        },
      ],
    }),
    {
      headers: authHeaders(token),
      tags: { name: 'e2e_probe_fail' },
    }
  );

  const failPutOk = check(failPut, {
    'probe switch to /fail 200': (r) => r.status === 200,
  });
  if (!failPutOk) {
    incidentProbeSuccess.add(0);
    return;
  }

  let openedIncidentId = null;
  const openDeadline = Date.now() + PROBE_TIMEOUT_SECONDS * 1000;
  while (Date.now() < openDeadline && !openedIncidentId) {
    const incRes = http.get(
      `${API_BASE_URL}/api/v1/monitors/${monitorId}/incidents?requestId=${requestId}&resolved=false&size=20`,
      {
        headers: authHeaders(token),
        tags: { name: 'e2e_probe_poll_open' },
      }
    );
    if (incRes.status === 200) {
      const body = safeJson(incRes);
      if (body && Array.isArray(body.items) && body.items.length > 0) {
        openedIncidentId = body.items[0].id;
        break;
      }
    }
    sleep(3);
  }

  const openedOk = check(openedIncidentId, {
    'probe opened incident': (id) => typeof id === 'string' && id.length > 0,
  });

  const recoverPut = http.put(
    `${API_BASE_URL}/api/v1/monitors/${monitorId}`,
    JSON.stringify({
      endpoints: [
        {
          id: requestId,
          path: '/ok/m0-e0',
          expectedStatusCode: 200,
        },
      ],
    }),
    {
      headers: authHeaders(token),
      tags: { name: 'e2e_probe_recover' },
    }
  );

  const recoverPutOk = check(recoverPut, {
    'probe restore /ok 200': (r) => r.status === 200,
  });

  if (!openedOk || !recoverPutOk) {
    incidentProbeSuccess.add(0);
    return;
  }

  let resolved = false;
  const resolveDeadline = Date.now() + PROBE_TIMEOUT_SECONDS * 1000;
  while (Date.now() < resolveDeadline && !resolved) {
    const detailRes = http.get(
      `${API_BASE_URL}/api/v1/incidents/${openedIncidentId}`,
      {
        headers: authHeaders(token),
        tags: { name: 'e2e_probe_poll_resolved' },
      }
    );
    if (detailRes.status === 200) {
      const body = safeJson(detailRes);
      if (body && body.isResolved === true) {
        resolved = true;
        break;
      }
    }
    sleep(3);
  }

  const resolvedOk = check(resolved, {
    'probe resolved incident': (r) => r === true,
  });

  incidentProbeSuccess.add(resolvedOk ? 1 : 0);
}

export function samplePrometheus() {
  let tickLagMs = queryPrometheusScalar(
    'histogram_quantile(0.95, sum by (le) (rate(monitor_urls_scheduler_tick_lag_seconds_bucket[5m]))) * 1000'
  );
  if (tickLagMs === null) {
    tickLagMs = queryPrometheusScalar('max(monitor_urls_scheduler_tick_lag_ms)');
  }
  if (tickLagMs !== null) {
    schedulerTickLagP95Ms.add(tickLagMs);
  }

  const outboxBacklog = queryPrometheusScalar('max(monitor_urls_outbox_backlog)');
  if (outboxBacklog !== null) {
    outboxBacklogGauge.add(outboxBacklog);
  }

  const hikariPending = queryPrometheusScalar('max(hikaricp_connections_pending)');
  if (hikariPending !== null) {
    hikariPendingGauge.add(hikariPending);
  }

  const kafkaLag = queryPrometheusScalar('max(kafka_consumer_fetch_manager_records_lag_max)');
  if (kafkaLag !== null) {
    kafkaConsumerLagGauge.add(kafkaLag);
  }
}

export function teardown(data) {
  if (KEEP_MONITORS) {
    console.log('KEEP_MONITORS=true — skipping monitor deletion teardown.');
    return;
  }
  if (data && data.token && Array.isArray(data.monitorIds)) {
    safeCleanup(data.token, data.monitorIds);
  }
}
