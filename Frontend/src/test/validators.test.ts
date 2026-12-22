import { describe, expect, it, vi } from 'vitest';
import {
  BatchEndpointsSchema,
  DateRangeSchema,
  MonitorFormSchema,
  MonitorRequestFormSchema,
  PasswordSchema,
  RequestConfigSchema,
  STRICT_JSON_PATH_REGEX,
  createRequestConfigSchema,
  detectClientSsrfWarnings,
  normalizeMonitorUrl,
  normalizeRelativePath,
  parseInOperatorExpected,
  utf8Bytes,
} from '../lib/validators';
import { computeNextRunAt, computeQuota, isNonIdempotentMethod } from '../lib/schedule';
import { formatDurationMs, formatUtcTimestamp } from '../lib/utils';
import { REDACTED_VALUE } from '../types/monitor';

const validEndpointBase = {
  name: 'Health Check',
  path: '/health',
  requestMethod: 'GET' as const,
  intervalSeconds: 60,
  timeoutMs: 5000,
  expectedStatusCode: 200,
  expectedResponseTimeMs: null,
  failureThreshold: 3,
  recoveryThreshold: 2,
  isActive: true,
  inheritsMonitorDefaults: true,
};

describe('UTF-8 byte length & PasswordSchema', () => {
  it('measures multi-byte UTF-8 characters accurately and enforces <= 72 bytes', () => {
    const combining = 'e\u0301'; // 2 UTF-16 code units, 3 UTF-8 bytes
    expect(utf8Bytes(combining)).toBe(3);

    const exact72 = 'a'.repeat(68) + '🚀'; // 68 + 4 = 72 bytes
    const over73 = 'a'.repeat(69) + '🚀'; // 69 + 4 = 73 bytes
    expect(utf8Bytes(exact72)).toBe(72);
    expect(utf8Bytes(over73)).toBe(73);

    expect(PasswordSchema.safeParse(exact72).success).toBe(true);
    expect(PasswordSchema.safeParse(over73).success).toBe(false);
    expect(PasswordSchema.safeParse('short').success).toBe(false);
  });
});

describe('SSRF URL validation & warnings', () => {
  it('rejects fragments including trailing #, userinfo, % zone IDs, and private/loopback/ULA targets', () => {
    expect(normalizeMonitorUrl('https://api.example.com/#').ok).toBe(false);
    expect(normalizeMonitorUrl('https://api.example.com/path#frag').ok).toBe(false);
    expect(normalizeMonitorUrl('https://user:pass@api.example.com').ok).toBe(false);
    expect(normalizeMonitorUrl('https://@api.example.com').ok).toBe(false);
    expect(normalizeMonitorUrl('https://[fe80::1%eth0]/').ok).toBe(false);
    expect(normalizeMonitorUrl('https://[2606:4700:4700::1111%eth0]/').ok).toBe(false);
    expect(normalizeMonitorUrl('http://localhost:8080').ok).toBe(false);
    expect(normalizeMonitorUrl('http://sub.localhost').ok).toBe(false);
    expect(normalizeMonitorUrl('http://service.internal').ok).toBe(false);
    expect(normalizeMonitorUrl('http://127.0.0.1').ok).toBe(false);
    expect(normalizeMonitorUrl('http://10.0.0.5').ok).toBe(false);
    expect(normalizeMonitorUrl('http://172.16.5.1').ok).toBe(false);
    expect(normalizeMonitorUrl('http://192.168.1.1').ok).toBe(false);
    expect(normalizeMonitorUrl('http://169.254.169.254/latest/meta-data').ok).toBe(false);
    expect(normalizeMonitorUrl('http://224.0.0.1').ok).toBe(false);
    expect(normalizeMonitorUrl('http://[::1]/').ok).toBe(false);
    expect(normalizeMonitorUrl('http://[fc00::1]/').ok).toBe(false);
    expect(normalizeMonitorUrl('http://[fd12:3456::1]/').ok).toBe(false);
    expect(normalizeMonitorUrl('http://[::ffff:127.0.0.1]/').ok).toBe(false);
    expect(normalizeMonitorUrl('ftp://example.com').ok).toBe(false);
  });

  it('allows public bracketed IPv6 literals and valid https hosts', () => {
    const ipv6 = normalizeMonitorUrl('https://[2606:4700:4700::1111]/');
    expect(ipv6.ok).toBe(true);
    if (ipv6.ok) {
      expect(ipv6.port).toBe(443);
    }

    const domain = normalizeMonitorUrl('https://api.example.com.');
    expect(domain.ok).toBe(true);
  });

  it('flags non-80/443 ports and .local/.arpa/.localdomain suffixes non-blockingly', () => {
    expect(detectClientSsrfWarnings('https://api.example.com:8080')).toHaveLength(1);
    expect(detectClientSsrfWarnings('http://printer.local')).toHaveLength(1);
    expect(detectClientSsrfWarnings('https://host.arpa:8443')).toHaveLength(2);
    expect(detectClientSsrfWarnings('https://host.localdomain')).toHaveLength(1);
    expect(detectClientSsrfWarnings('https://api.example.com')).toEqual([]);
  });
});

describe('Relative path & endpoint validations', () => {
  it('normalizes relative paths and rejects scheme, //, backslash, #, or whitespace', () => {
    expect(normalizeRelativePath('')).toEqual({ ok: true, normalized: '/' });
    expect(normalizeRelativePath('v1/health')).toEqual({ ok: true, normalized: '/v1/health' });
    expect(normalizeRelativePath('/v1/health?ok=true')).toEqual({
      ok: true,
      normalized: '/v1/health?ok=true',
    });
    expect(normalizeRelativePath('https://evil.com/x').ok).toBe(false);
    expect(normalizeRelativePath('//evil.com/x').ok).toBe(false);
    expect(normalizeRelativePath('/a\\b').ok).toBe(false);
    expect(normalizeRelativePath('/a#frag').ok).toBe(false);
    expect(normalizeRelativePath('/a b').ok).toBe(false);
    expect(normalizeRelativePath('/' + 'a'.repeat(2048)).ok).toBe(false);
  });

  it('enforces integer bounds on MonitorRequestFormSchema', () => {
    expect(MonitorRequestFormSchema.safeParse(validEndpointBase).success).toBe(true);
    expect(
      MonitorRequestFormSchema.safeParse({ ...validEndpointBase, intervalSeconds: 59 }).success,
    ).toBe(false);
    expect(
      MonitorRequestFormSchema.safeParse({ ...validEndpointBase, intervalSeconds: 60.5 }).success,
    ).toBe(false);
    expect(
      MonitorRequestFormSchema.safeParse({ ...validEndpointBase, timeoutMs: 99 }).success,
    ).toBe(false);
    expect(
      MonitorRequestFormSchema.safeParse({ ...validEndpointBase, timeoutMs: 60_001 }).success,
    ).toBe(false);
    expect(
      MonitorRequestFormSchema.safeParse({ ...validEndpointBase, expectedStatusCode: 99 }).success,
    ).toBe(false);
    expect(
      MonitorRequestFormSchema.safeParse({ ...validEndpointBase, expectedStatusCode: 600 }).success,
    ).toBe(false);
    expect(
      MonitorRequestFormSchema.safeParse({ ...validEndpointBase, failureThreshold: 0 }).success,
    ).toBe(false);
    expect(
      MonitorRequestFormSchema.safeParse({ ...validEndpointBase, recoveryThreshold: 0 }).success,
    ).toBe(false);
  });
});

describe('MonitorFormSchema mutual exclusion & duplicate endpoints', () => {
  it('rejects simultaneous clearDefault* and explicit default value', () => {
    const valid = MonitorFormSchema.safeParse({
      name: 'Core API',
      url: 'https://api.example.com',
      isActive: true,
      clearDefaultIntervalSeconds: true,
      defaultIntervalSeconds: null,
      clearDefaultTimeoutMs: false,
      defaultTimeoutMs: 5000,
    });
    expect(valid.success).toBe(true);

    const invalidInterval = MonitorFormSchema.safeParse({
      name: 'Core API',
      url: 'https://api.example.com',
      isActive: true,
      clearDefaultIntervalSeconds: true,
      defaultIntervalSeconds: 60,
    });
    expect(invalidInterval.success).toBe(false);

    const invalidTimeout = MonitorFormSchema.safeParse({
      name: 'Core API',
      url: 'https://api.example.com',
      isActive: true,
      clearDefaultTimeoutMs: true,
      defaultTimeoutMs: 5000,
    });
    expect(invalidTimeout.success).toBe(false);
  });

  it('rejects duplicate (normalizedPath, normalizedMethod) tuples in inline endpoints and batch', () => {
    const dupMonitor = MonitorFormSchema.safeParse({
      name: 'Core API',
      url: 'https://api.example.com',
      isActive: true,
      endpoints: [
        { ...validEndpointBase, path: 'health', requestMethod: 'GET' },
        { ...validEndpointBase, name: 'Duplicate', path: '/health', requestMethod: 'GET' },
      ],
    });
    expect(dupMonitor.success).toBe(false);

    const distinctMethod = MonitorFormSchema.safeParse({
      name: 'Core API',
      url: 'https://api.example.com',
      isActive: true,
      endpoints: [
        { ...validEndpointBase, path: '/health', requestMethod: 'GET' },
        { ...validEndpointBase, name: 'Post Health', path: '/health', requestMethod: 'POST' },
      ],
    });
    expect(distinctMethod.success).toBe(true);

    expect(
      BatchEndpointsSchema.safeParse({
        endpoints: [
          { ...validEndpointBase, path: 'items', requestMethod: 'GET' },
          { ...validEndpointBase, name: 'Dup', path: '/items', requestMethod: 'GET' },
        ],
      }).success,
    ).toBe(false);
  });
});

describe('RequestConfigSchema, strict JSONPath, IN parser & redaction guards', () => {
  it('enforces 65,536 UTF-8 byte limit on body content', () => {
    const exact64k = 'a'.repeat(65_536);
    const over64k = 'a'.repeat(65_537);
    expect(
      RequestConfigSchema.safeParse({
        body: { contentType: 'text/plain', content: exact64k, isSecret: false },
      }).success,
    ).toBe(true);
    expect(
      RequestConfigSchema.safeParse({
        body: { contentType: 'text/plain', content: over64k, isSecret: false },
      }).success,
    ).toBe(false);
  });

  it('rejects literal REDACTED_VALUE across headers, body, and auth', () => {
    expect(
      RequestConfigSchema.safeParse({
        headers: [{ name: 'Authorization', value: REDACTED_VALUE, isSecret: true }],
      }).success,
    ).toBe(false);
    expect(
      RequestConfigSchema.safeParse({
        body: { contentType: 'application/json', content: REDACTED_VALUE, isSecret: true },
      }).success,
    ).toBe(false);
    expect(
      RequestConfigSchema.safeParse({
        auth: { type: 'BEARER', token: REDACTED_VALUE },
      }).success,
    ).toBe(false);
  });

  it('requires replacement when keptSecret is left empty without duplicating BEARER token errors', () => {
    const schema = createRequestConfigSchema({
      mode: 'request',
      keptSecretsState: { redactedHeaderNames: ['x-secret'], redactedAuthType: 'BEARER' },
    });
    expect(
      schema.safeParse({
        headers: [{ name: 'X-Secret', value: '', isSecret: true }],
      }).success,
    ).toBe(false);
    expect(
      schema.safeParse({
        headers: [{ name: 'X-Secret', value: 'new-token', isSecret: true }],
      }).success,
    ).toBe(true);

    const emptyBearer = schema.safeParse({
      auth: { type: 'BEARER', token: '' },
    });
    expect(emptyBearer.success).toBe(false);
    if (!emptyBearer.success) {
      const tokenIssues = emptyBearer.error.issues.filter(
        (issue) => issue.path.join('.') === 'auth.token',
      );
      expect(tokenIssues).toHaveLength(1);
    }
  });

  it('forbids body and assertions in monitor-defaults mode', () => {
    const defaultsSchema = createRequestConfigSchema({ mode: 'monitor-defaults' });
    expect(
      defaultsSchema.safeParse({
        headers: [{ name: 'X-Env', value: 'prod', isSecret: false }],
        auth: { type: 'BEARER', token: 'abc' },
      }).success,
    ).toBe(true);
    expect(
      defaultsSchema.safeParse({
        body: { contentType: 'application/json', content: '{}', isSecret: false },
      }).success,
    ).toBe(false);
    expect(
      defaultsSchema.safeParse({
        assertions: { acceptedStatusCodes: [200, 201] },
      }).success,
    ).toBe(false);
  });

  it('validates strict jsonPath syntax and parseInOperatorExpected', () => {
    expect(STRICT_JSON_PATH_REGEX.test('$.data.items[0].status')).toBe(true);
    expect(STRICT_JSON_PATH_REGEX.test('$[0].id')).toBe(true);
    expect(STRICT_JSON_PATH_REGEX.test('$..status')).toBe(false);
    expect(STRICT_JSON_PATH_REGEX.test('data.status')).toBe(false);

    expect(parseInOperatorExpected('["UP", 200, true]')).toEqual(['UP', 200, true]);
    expect(parseInOperatorExpected('UP, 200, false, -5.5')).toEqual(['UP', 200, false, -5.5]);
    expect(() => parseInOperatorExpected('')).toThrow();
    expect(() => parseInOperatorExpected('[null]')).toThrow();
  });
});

describe('S-2 schedule math, configurable quota & DateRangeSchema', () => {
  it('computes exact integer epoch ms matching t0 + k * interval', () => {
    const t0Iso = '2026-12-01T00:00:00.000Z';
    const t0Ms = Date.parse(t0Iso);

    // Before anchor -> k = 0 -> t0
    expect(computeNextRunAt(t0Iso, 60, t0Ms - 5_000)?.getTime()).toBe(t0Ms);
    // Exactly at anchor -> next slot k = 1 -> t0 + 60_000
    expect(computeNextRunAt(t0Iso, 60, t0Ms)?.getTime()).toBe(t0Ms + 60_000);
    // 125s after anchor -> k = 3 -> t0 + 180_000
    expect(computeNextRunAt(t0Iso, 60, t0Ms + 125_000)?.getTime()).toBe(t0Ms + 180_000);
  });

  it('uses configurable quota defaulting to 20 and guards displayQuota >= endpoints.length', () => {
    vi.unstubAllEnvs();
    const nominal = computeQuota(4);
    expect(nominal.configuredLimit).toBe(20);
    expect(nominal.displayQuota).toBe(20);
    expect(nominal.tone).toBe('normal');

    const warning = computeQuota(16);
    expect(warning.tone).toBe('warning');

    const full = computeQuota(20);
    expect(full.tone).toBe('full');

    const overflow = computeQuota(25);
    expect(overflow.displayQuota).toBe(25);
    expect(overflow.tone).toBe('full');
  });

  it('validates DateRangeSchema allowing from === to and rejecting from > to', () => {
    expect(
      DateRangeSchema.safeParse({
        from: '2026-12-01T00:00:00Z',
        to: '2026-12-01T00:00:00Z',
      }).success,
    ).toBe(true);
    expect(DateRangeSchema.safeParse({ from: '', to: '' }).success).toBe(true);
    expect(
      DateRangeSchema.safeParse({
        from: '2026-12-02T00:00:00Z',
        to: '2026-12-01T00:00:00Z',
      }).success,
    ).toBe(false);
  });

  it('identifies non-idempotent methods and formats timestamps/durations cleanly', () => {
    expect(isNonIdempotentMethod('POST')).toBe(true);
    expect(isNonIdempotentMethod('DELETE')).toBe(true);
    expect(isNonIdempotentMethod('GET')).toBe(false);
    expect(formatUtcTimestamp('2026-12-01T05:06:07Z')).toBe('2026-12-01 05:06:07 UTC');
    expect(formatDurationMs('2026-12-01T00:00:00Z', null)).toBe('Ongoing');
    expect(formatDurationMs('2026-12-01T00:00:00Z', '2026-12-01T00:02:05Z')).toBe('2m 5s');
  });
});
