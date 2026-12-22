import { z } from 'zod';
import {
  MAX_BODY_UTF8_BYTES,
  REDACTED_VALUE,
  type AuthType,
} from '../types/monitor';

export const STRICT_JSON_PATH_REGEX = /^\$(?:\.[A-Za-z0-9_-]+|\[\d+\])+$/;

export const utf8Bytes = (s: string): number => new TextEncoder().encode(s).length;

export const noControlOrCrlf = (s: string): boolean => !/[\r\n\0]/.test(s);

export const HttpMethodSchema = z.enum([
  'GET',
  'HEAD',
  'POST',
  'PUT',
  'DELETE',
  'PATCH',
  'OPTIONS',
]);

export const AuthTypeSchema = z.enum(['NONE', 'BEARER', 'BASIC', 'API_KEY']);
export const ApiKeyLocationSchema = z.enum(['HEADER', 'QUERY']);
export const JsonPathOperatorSchema = z.enum([
  'EQUALS',
  'NOT_EQUALS',
  'CONTAINS',
  'EXISTS',
  'NOT_EXISTS',
  'GT',
  'GTE',
  'LT',
  'LTE',
  'IN',
]);

export function parseInOperatorExpected(raw: string): Array<string | number | boolean> {
  const trimmed = raw.trim();
  if (!trimmed) {
    throw new Error('IN operator requires at least one expected value');
  }

  if (trimmed.startsWith('[')) {
    let parsed: unknown;
    try {
      parsed = JSON.parse(trimmed);
    } catch {
      throw new Error('IN operator expected value must be a valid JSON array');
    }
    if (!Array.isArray(parsed) || parsed.length === 0) {
      throw new Error('IN operator JSON array must contain at least one item');
    }
    for (const item of parsed) {
      const validPrimitive =
        typeof item === 'string' ||
        (typeof item === 'number' && Number.isFinite(item)) ||
        typeof item === 'boolean';
      if (!validPrimitive) {
        throw new Error('IN operator items must be string, number, or boolean primitives');
      }
    }
    return parsed as Array<string | number | boolean>;
  }

  const parts = trimmed
    .split(',')
    .map((part) => part.trim())
    .filter((part) => part.length > 0);

  if (parts.length === 0) {
    throw new Error('IN operator requires at least one expected value');
  }

  return parts.map((item) => {
    if (item === 'true') return true;
    if (item === 'false') return false;
    if (/^-?\d+(?:\.\d+)?$/.test(item)) {
      return Number(item);
    }
    return item;
  });
}

function parseIpv4Bytes(host: string): [number, number, number, number] | null {
  const parts = host.split('.');
  if (parts.length !== 4) {
    return null;
  }
  const nums: number[] = [];
  for (const part of parts) {
    if (!/^\d{1,3}$/.test(part)) {
      return null;
    }
    const n = Number(part);
    if (!Number.isInteger(n) || n < 0 || n > 255) {
      return null;
    }
    nums.push(n);
  }
  return [nums[0], nums[1], nums[2], nums[3]];
}

function isRestrictedIpv4(bytes: [number, number, number, number]): boolean {
  const [a, b, c, d] = bytes;
  // 0.0.0.0/8 ("this network") & 127.0.0.0/8 (loopback)
  if (a === 0 || a === 127) {
    return true;
  }
  // 10.0.0.0/8 (private)
  if (a === 10) {
    return true;
  }
  // 172.16.0.0/12 (private)
  if (a === 172 && b >= 16 && b <= 31) {
    return true;
  }
  // 192.168.0.0/16 (private)
  if (a === 192 && b === 168) {
    return true;
  }
  // 169.254.0.0/16 (link-local / cloud metadata)
  if (a === 169 && b === 254) {
    return true;
  }
  // 224.0.0.0/4 (multicast) & 255.255.255.255 (broadcast)
  if ((a >= 224 && a <= 239) || (a === 255 && b === 255 && c === 255 && d === 255)) {
    return true;
  }
  return false;
}

function parseIpv6Bytes(rawHost: string): Uint8Array | null {
  if (!rawHost.includes(':')) {
    return null;
  }
  let host = rawHost.toLowerCase();

  // Handle dotted-quad tail like ::ffff:127.0.0.1
  const lastColon = host.lastIndexOf(':');
  const tail = host.slice(lastColon + 1);
  if (tail.includes('.')) {
    const ipv4 = parseIpv4Bytes(tail);
    if (!ipv4) {
      return null;
    }
    const hi = ((ipv4[0] << 8) | ipv4[1]).toString(16);
    const lo = ((ipv4[2] << 8) | ipv4[3]).toString(16);
    host = `${host.slice(0, lastColon + 1)}${hi}:${lo}`;
  }

  const doubleColonParts = host.split('::');
  if (doubleColonParts.length > 2) {
    return null;
  }

  const leftGroups = doubleColonParts[0] ? doubleColonParts[0].split(':') : [];
  const rightGroups =
    doubleColonParts.length === 2 && doubleColonParts[1] ? doubleColonParts[1].split(':') : [];

  const totalExplicit = leftGroups.length + rightGroups.length;
  if (doubleColonParts.length === 1 && totalExplicit !== 8) {
    return null;
  }
  if (doubleColonParts.length === 2 && totalExplicit >= 8) {
    return null;
  }

  const missing = 8 - totalExplicit;
  const groups = [
    ...leftGroups,
    ...Array.from({ length: missing }, () => '0'),
    ...rightGroups,
  ];
  if (groups.length !== 8) {
    return null;
  }

  const bytes = new Uint8Array(16);
  for (let i = 0; i < 8; i++) {
    const g = groups[i];
    if (!/^[0-9a-f]{1,4}$/.test(g)) {
      return null;
    }
    const val = parseInt(g, 16);
    bytes[i * 2] = (val >> 8) & 0xff;
    bytes[i * 2 + 1] = val & 0xff;
  }
  return bytes;
}

function isRestrictedIpv6(bytes: Uint8Array): boolean {
  // Unspecified ::
  if (bytes.every((b) => b === 0)) {
    return true;
  }
  // Loopback ::1
  if (bytes.slice(0, 15).every((b) => b === 0) && bytes[15] === 1) {
    return true;
  }
  // Link-local fe80::/10
  if (bytes[0] === 0xfe && (bytes[1] & 0xc0) === 0x80) {
    return true;
  }
  // Deprecated site-local fec0::/10
  if (bytes[0] === 0xfe && (bytes[1] & 0xc0) === 0xc0) {
    return true;
  }
  // Multicast ff00::/8
  if (bytes[0] === 0xff) {
    return true;
  }
  // Unique Local Address fc00::/7
  if ((bytes[0] & 0xfe) === 0xfc) {
    return true;
  }
  // IPv4-mapped ::ffff:0:0/96
  const isV4Mapped =
    bytes.slice(0, 10).every((b) => b === 0) && bytes[10] === 0xff && bytes[11] === 0xff;
  if (isV4Mapped) {
    return isRestrictedIpv4([bytes[12], bytes[13], bytes[14], bytes[15]]);
  }
  return false;
}

export type NormalizeMonitorUrlResult =
  | { ok: true; normalized: string; host: string; port: number }
  | { ok: false; error: string };

export function normalizeMonitorUrl(rawUrl: string): NormalizeMonitorUrlResult {
  const trimmed = rawUrl.trim();
  if (!trimmed) {
    return { ok: false, error: 'Monitor URL must not be blank' };
  }
  if (trimmed.length > 2048) {
    return { ok: false, error: 'Monitor URL must not exceed 2048 characters' };
  }
  if (trimmed.includes('#')) {
    return { ok: false, error: 'Monitor URL must not include fragments (#)' };
  }

  const schemeSep = trimmed.indexOf('://');
  if (schemeSep > 0) {
    const afterScheme = trimmed.slice(schemeSep + 3);
    const authEnd = afterScheme.search(/[/?]/);
    const authority = authEnd >= 0 ? afterScheme.slice(0, authEnd) : afterScheme;
    if (authority.includes('@')) {
      return { ok: false, error: 'Monitor URL must not include credentials or userinfo' };
    }
    if (authority.includes('[')) {
      const closeBracket = authority.indexOf(']');
      const bracketed = closeBracket >= 0 ? authority.slice(0, closeBracket + 1) : authority;
      if (bracketed.includes('%')) {
        return { ok: false, error: 'Monitor URL host must not include an IPv6 zone identifier' };
      }
    }
  }

  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    return { ok: false, error: 'Monitor URL is not a valid URI' };
  }

  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    return { ok: false, error: 'Monitor URL scheme must be http or https' };
  }
  if (parsed.username || parsed.password) {
    return { ok: false, error: 'Monitor URL must not include credentials or userinfo' };
  }

  let normalizedHost = parsed.hostname.toLowerCase();
  while (normalizedHost.endsWith('.')) {
    normalizedHost = normalizedHost.slice(0, -1);
  }
  if (!normalizedHost) {
    return { ok: false, error: 'Monitor URL must include a valid host' };
  }

  const ipCandidate =
    normalizedHost.startsWith('[') && normalizedHost.endsWith(']')
      ? normalizedHost.slice(1, -1)
      : normalizedHost;

  if (ipCandidate.includes('%') || ipCandidate.includes('%25')) {
    return { ok: false, error: 'Monitor URL host must not include an IPv6 zone identifier' };
  }

  if (
    ipCandidate === 'localhost' ||
    ipCandidate.endsWith('.localhost') ||
    ipCandidate.endsWith('.internal')
  ) {
    return { ok: false, error: `Monitor URL host is not allowed: ${ipCandidate}` };
  }

  const ipv4Bytes = parseIpv4Bytes(ipCandidate);
  if (ipv4Bytes && isRestrictedIpv4(ipv4Bytes)) {
    return {
      ok: false,
      error: 'Monitor URL must not target loopback, private, link-local, or multicast IP addresses',
    };
  }

  const ipv6Bytes = parseIpv6Bytes(ipCandidate);
  if (ipv6Bytes && isRestrictedIpv6(ipv6Bytes)) {
    return {
      ok: false,
      error: 'Monitor URL must not target loopback, private, link-local, or multicast IP addresses',
    };
  }

  const port = parsed.port
    ? Number(parsed.port)
    : parsed.protocol === 'https:'
      ? 443
      : 80;

  return {
    ok: true,
    normalized: trimmed,
    host: ipCandidate,
    port,
  };
}

export function detectClientSsrfWarnings(rawUrl: string): string[] {
  const result = normalizeMonitorUrl(rawUrl);
  if (!result.ok) {
    return [];
  }
  const warnings: string[] = [];
  if (result.port !== 80 && result.port !== 443) {
    warnings.push(
      `Port ${result.port} is outside worker allowed ports (80, 443); workers and Test All Endpoints will block execution.`,
    );
  }
  if (
    result.host.endsWith('.local') ||
    result.host.endsWith('.arpa') ||
    result.host.endsWith('.localdomain')
  ) {
    warnings.push(
      `Hostname "${result.host}" uses a worker-blocked suffix (.local, .arpa, .localdomain); workers and Test All Endpoints will block execution.`,
    );
  }
  return warnings;
}

export type NormalizeRelativePathResult =
  | { ok: true; normalized: string }
  | { ok: false; error: string };

export function normalizeRelativePath(rawPath: string): NormalizeRelativePathResult {
  const trimmed = rawPath.trim();
  if (!trimmed) {
    return { ok: true, normalized: '/' };
  }
  if (
    trimmed.includes('://') ||
    trimmed.includes('//') ||
    trimmed.includes('\\') ||
    trimmed.includes('#')
  ) {
    return {
      ok: false,
      error: "Request path must be a relative endpoint path without scheme, '//', '\\', or '#'",
    };
  }
  for (let i = 0; i < trimmed.length; i++) {
    const code = trimmed.charCodeAt(i);
    if (/\s/.test(trimmed[i]) || code <= 0x1f || code === 0x7f) {
      return {
        ok: false,
        error: 'Request path must not contain whitespace or control characters',
      };
    }
  }
  const normalized = trimmed.startsWith('/') ? trimmed : `/${trimmed}`;
  if (normalized.length > 2048) {
    return { ok: false, error: 'Request path must not exceed 2048 characters' };
  }
  return { ok: true, normalized };
}

export const PasswordSchema = z
  .string()
  .min(8, { error: 'Password must be at least 8 characters' })
  .refine((val) => utf8Bytes(val) <= 72, {
    error: 'Password must not exceed 72 UTF-8 bytes',
  });

const EmailFieldSchema = z
  .string()
  .trim()
  .min(1, { error: 'Email is required' })
  .pipe(z.email({ error: 'Email must be valid' }))
  .refine((val) => val.length <= 255, {
    error: 'Email must not exceed 255 characters',
  });

export const RegisterSchema = z.object({
  email: EmailFieldSchema,
  password: PasswordSchema,
});

export const LoginSchema = z.object({
  email: EmailFieldSchema,
  password: z
    .string()
    .min(1, { error: 'Password is required' })
    .refine((val) => utf8Bytes(val) <= 72, {
      error: 'Password must not exceed 72 UTF-8 bytes',
    }),
});

export const VerifyTokenSchema = z.object({
  token: z.string().trim().min(1, { error: 'Verification token is required' }),
});

export const ResendEmailSchema = z.object({
  email: EmailFieldSchema,
});

export const HeaderInputSchema = z
  .object({
    name: z
      .string()
      .trim()
      .min(1, { error: 'Header name must not be blank' })
      .max(256, { error: 'Header name must not exceed 256 characters' })
      .refine(noControlOrCrlf, {
        error: 'Header name must not contain CR, LF, or NUL characters',
      }),
    value: z
      .string()
      .max(8192, { error: 'Header value must not exceed 8192 characters' })
      .refine(noControlOrCrlf, {
        error: 'Header value must not contain CR, LF, or NUL characters',
      })
      .refine((val) => val !== REDACTED_VALUE, {
        error: "Literal '********' placeholder is not allowed; enter a replacement value",
      }),
    isSecret: z.boolean().optional().default(false),
  })
  .superRefine((val, ctx) => {
    const normalizedName = val.name.trim().toLowerCase();
    const effectiveSecret =
      val.isSecret ||
      normalizedName === 'authorization' ||
      normalizedName === 'cookie' ||
      normalizedName === 'x-api-key';
    if (effectiveSecret && val.value.trim().length === 0) {
      ctx.addIssue({
        code: 'custom',
        path: ['value'],
        message: 'Secret header requires a replacement value or rule removal',
      });
    }
  });

export const BodyInputSchema = z
  .object({
    contentType: z
      .string()
      .trim()
      .max(255, { error: 'Body contentType must not exceed 255 characters' })
      .refine(noControlOrCrlf, {
        error: 'Body contentType must not contain CR, LF, or NUL characters',
      })
      .nullable()
      .optional(),
    content: z
      .string()
      .refine((val) => utf8Bytes(val) <= MAX_BODY_UTF8_BYTES, {
        error: 'Request body exceeds maximum allowed size of 65,536 UTF-8 bytes',
      })
      .refine((val) => val !== REDACTED_VALUE, {
        error: "Literal '********' placeholder is not allowed; enter replacement body content",
      })
      .nullable()
      .optional(),
    isSecret: z.boolean().optional().default(false),
  })
  .superRefine((val, ctx) => {
    if (val.isSecret && (!val.content || val.content.length === 0)) {
      ctx.addIssue({
        code: 'custom',
        path: ['content'],
        message: 'Secret body requires replacement content or disabling secret body',
      });
    }
  });

export const AuthInputSchema = z
  .object({
    type: AuthTypeSchema,
    token: z.string().nullable().optional(),
    username: z.string().nullable().optional(),
    password: z.string().nullable().optional(),
    apiKeyName: z.string().nullable().optional(),
    apiKeyIn: ApiKeyLocationSchema.nullable().optional(),
    apiKeyValue: z.string().nullable().optional(),
  })
  .superRefine((val, ctx) => {
    const checkCredential = (
      field: 'token' | 'username' | 'password' | 'apiKeyValue',
      raw: string | null | undefined,
      required: boolean,
      label: string,
    ) => {
      if (raw === REDACTED_VALUE) {
        ctx.addIssue({
          code: 'custom',
          path: [field],
          message: `Literal '********' placeholder is not allowed for ${label}`,
        });
        return;
      }
      if (required && (!raw || raw.trim().length === 0)) {
        ctx.addIssue({
          code: 'custom',
          path: [field],
          message: `${label} is required`,
        });
        return;
      }
      if (raw != null) {
        if (raw.length > 8192) {
          ctx.addIssue({
            code: 'custom',
            path: [field],
            message: `${label} must not exceed 8192 characters`,
          });
        }
        if (!noControlOrCrlf(raw)) {
          ctx.addIssue({
            code: 'custom',
            path: [field],
            message: `${label} must not contain CR, LF, or NUL characters`,
          });
        }
      }
    };

    if (val.type === 'BEARER') {
      checkCredential('token', val.token, true, 'BEARER token');
    } else if (val.type === 'BASIC') {
      checkCredential('username', val.username, true, 'BASIC username');
      checkCredential('password', val.password, true, 'BASIC password');
    } else if (val.type === 'API_KEY') {
      if (!val.apiKeyName || val.apiKeyName.trim().length === 0) {
        ctx.addIssue({
          code: 'custom',
          path: ['apiKeyName'],
          message: 'API key name is required',
        });
      } else {
        if (val.apiKeyName.trim().length > 256) {
          ctx.addIssue({
            code: 'custom',
            path: ['apiKeyName'],
            message: 'apiKeyName must not exceed 256 characters',
          });
        }
        if (!noControlOrCrlf(val.apiKeyName)) {
          ctx.addIssue({
            code: 'custom',
            path: ['apiKeyName'],
            message: 'apiKeyName must not contain CR, LF, or NUL characters',
          });
        }
      }
      checkCredential('apiKeyValue', val.apiKeyValue, true, 'API key value');
    }
  });

export const JsonPathAssertionSchema = z
  .object({
    path: z
      .string()
      .trim()
      .min(1, { error: 'jsonPath assertion path must not be blank' })
      .max(256, { error: 'jsonPath assertion path must not exceed 256 characters' })
      .regex(STRICT_JSON_PATH_REGEX, {
        error: 'jsonPath assertion path must use bounded dot/index syntax (e.g. $.data.items[0].status)',
      }),
    op: JsonPathOperatorSchema,
    expected: z.unknown().optional(),
  })
  .superRefine((val, ctx) => {
    if (val.op === 'EXISTS' || val.op === 'NOT_EXISTS') {
      return;
    }
    if (val.expected === undefined || val.expected === null || val.expected === '') {
      ctx.addIssue({
        code: 'custom',
        path: ['expected'],
        message: `jsonPath assertion requires expected value for op ${val.op}`,
      });
      return;
    }
    if (val.op === 'IN') {
      if (!Array.isArray(val.expected) || val.expected.length === 0) {
        ctx.addIssue({
          code: 'custom',
          path: ['expected'],
          message: 'IN operator requires a non-empty array of primitive expected values',
        });
      }
    }
  });

export const AssertionsSchema = z.object({
  acceptedStatusCodes: z
    .array(
      z
        .number()
        .int({ error: 'HTTP status code must be an integer' })
        .min(100, { error: 'HTTP status code must be >= 100' })
        .max(599, { error: 'HTTP status code must be <= 599' }),
    )
    .max(20, { error: 'Too many acceptedStatusCodes assertions (max 20)' })
    .optional(),
  bodyContains: z
    .array(
      z
        .string()
        .min(1, { error: 'bodyContains fragment must not be empty' })
        .max(1024, { error: 'bodyContains fragment must not exceed 1024 characters' }),
    )
    .max(20, { error: 'Too many bodyContains assertions (max 20)' })
    .optional(),
  headerEquals: z
    .record(
      z
        .string()
        .trim()
        .min(1, { error: 'Header name must not be blank' })
        .max(256, { error: 'Header name must not exceed 256 characters' })
        .refine(noControlOrCrlf, {
          error: 'Header name must not contain CR, LF, or NUL characters',
        }),
      z
        .string()
        .max(8192, { error: 'Header value must not exceed 8192 characters' })
        .refine(noControlOrCrlf, {
          error: 'Header value must not contain CR, LF, or NUL characters',
        }),
    )
    .refine((obj) => Object.keys(obj).length <= 20, {
      error: 'Too many headerEquals assertions (max 20)',
    })
    .optional(),
  jsonPath: z
    .array(JsonPathAssertionSchema)
    .max(20, { error: 'Too many jsonPath assertions (max 20)' })
    .optional(),
});

export interface KeptSecretsState {
  redactedHeaderNames?: string[];
  hasRedactedBody?: boolean;
  redactedAuthType?: AuthType | null;
}

export interface CreateRequestConfigSchemaOptions {
  mode: 'request' | 'monitor-defaults';
  keptSecretsState?: KeptSecretsState;
}

function hasNonEmptyAssertions(assertions: z.infer<typeof AssertionsSchema> | null | undefined): boolean {
  if (!assertions) {
    return false;
  }
  return (
    (assertions.acceptedStatusCodes?.length ?? 0) > 0 ||
    (assertions.bodyContains?.length ?? 0) > 0 ||
    Object.keys(assertions.headerEquals ?? {}).length > 0 ||
    (assertions.jsonPath?.length ?? 0) > 0
  );
}

function hasNonEmptyBody(body: z.infer<typeof BodyInputSchema> | null | undefined): boolean {
  if (!body) {
    return false;
  }
  return (
    (body.content !== null && body.content !== undefined && body.content.length > 0) ||
    (body.contentType !== null && body.contentType !== undefined && body.contentType.trim().length > 0) ||
    Boolean(body.isSecret)
  );
}

export function createRequestConfigSchema(options: CreateRequestConfigSchemaOptions) {
  const { mode, keptSecretsState } = options;

  return z
    .object({
      schemaVersion: z.number().int().optional(),
      headers: z
        .array(HeaderInputSchema)
        .max(50, { error: 'Too many headers; maximum allowed is 50' })
        .optional(),
      body: BodyInputSchema.nullable().optional(),
      auth: AuthInputSchema.nullable().optional(),
      assertions: AssertionsSchema.nullable().optional(),
    })
    .superRefine((val, ctx) => {
      if (mode === 'monitor-defaults') {
        if (hasNonEmptyBody(val.body) || val.body !== undefined && val.body !== null) {
          ctx.addIssue({
            code: 'custom',
            path: ['body'],
            message: 'Monitor defaultRequestConfig only supports headers and auth',
          });
        }
        if (hasNonEmptyAssertions(val.assertions) || val.assertions !== undefined && val.assertions !== null) {
          ctx.addIssue({
            code: 'custom',
            path: ['assertions'],
            message: 'Monitor defaultRequestConfig only supports headers and auth',
          });
        }
      }

      if (keptSecretsState?.redactedHeaderNames?.length && val.headers) {
        const redactedSet = new Set(
          keptSecretsState.redactedHeaderNames.map((n) => n.trim().toLowerCase()),
        );
        val.headers.forEach((header, idx) => {
          if (
            redactedSet.has(header.name.trim().toLowerCase()) &&
            header.value.trim().length === 0
          ) {
            ctx.addIssue({
              code: 'custom',
              path: ['headers', idx, 'value'],
              message: 'Enter a replacement secret or remove this header rule',
            });
          }
        });
      }

      if (
        keptSecretsState?.hasRedactedBody &&
        val.body &&
        (!val.body.content || val.body.content.length === 0)
      ) {
        ctx.addIssue({
          code: 'custom',
          path: ['body', 'content'],
          message: 'Enter replacement body content or clear the request body',
        });
      }
    });
}

export const RequestConfigSchema = createRequestConfigSchema({ mode: 'request' });

export const MonitorRequestFormSchema = z.object({
  id: z.uuid().nullable().optional(),
  name: z
    .string()
    .trim()
    .min(1, { error: 'Request name is required' })
    .max(255, { error: 'Request name must not exceed 255 characters' }),
  path: z.string().superRefine((val, ctx) => {
    const res = normalizeRelativePath(val);
    if (!res.ok) {
      ctx.addIssue({ code: 'custom', message: res.error });
    }
  }),
  requestMethod: HttpMethodSchema,
  intervalSeconds: z
    .number()
    .int({ error: 'intervalSeconds must be an integer' })
    .min(60, { error: 'intervalSeconds must be >= 60' })
    .nullable()
    .optional(),
  timeoutMs: z
    .number()
    .int({ error: 'timeoutMs must be an integer' })
    .min(100, { error: 'timeoutMs must be >= 100' })
    .max(60_000, { error: 'timeoutMs must not exceed 60000' })
    .nullable()
    .optional(),
  expectedStatusCode: z
    .number()
    .int({ error: 'expectedStatusCode must be an integer' })
    .min(100, { error: 'expectedStatusCode must be between 100 and 599' })
    .max(599, { error: 'expectedStatusCode must be between 100 and 599' }),
  expectedResponseTimeMs: z
    .number()
    .int({ error: 'expectedResponseTimeMs must be an integer' })
    .min(1, { error: 'expectedResponseTimeMs must be > 0' })
    .nullable()
    .optional(),
  failureThreshold: z
    .number()
    .int({ error: 'failureThreshold must be an integer' })
    .min(1, { error: 'failureThreshold must be >= 1' }),
  recoveryThreshold: z
    .number()
    .int({ error: 'recoveryThreshold must be an integer' })
    .min(1, { error: 'recoveryThreshold must be >= 1' }),
  isActive: z.boolean(),
  inheritsMonitorDefaults: z.boolean(),
  requestConfig: RequestConfigSchema.nullable().optional(),
});

export const EndpointInputSchema = MonitorRequestFormSchema;

function checkDuplicateEndpoints(
  endpoints: Array<{ path: string; requestMethod: string }>,
  ctx: z.RefinementCtx,
  prefixPath: Array<string | number>,
): void {
  const seen = new Set<string>();
  endpoints.forEach((ep, index) => {
    const normalizedPathRes = normalizeRelativePath(ep.path);
    const normalizedPath = normalizedPathRes.ok ? normalizedPathRes.normalized : ep.path.trim();
    const normalizedMethod = ep.requestMethod.trim().toUpperCase();
    const key = `${normalizedMethod}::${normalizedPath}`;
    if (seen.has(key)) {
      ctx.addIssue({
        code: 'custom',
        path: [...prefixPath, index, 'path'],
        message: `Duplicate endpoint (${normalizedMethod} ${normalizedPath})`,
      });
    } else {
      seen.add(key);
    }
  });
}

export const MonitorFormSchema = z
  .object({
    name: z
      .string()
      .trim()
      .min(1, { error: 'Monitor name is required' })
      .max(255, { error: 'Monitor name must not exceed 255 characters' }),
    url: z.string().superRefine((val, ctx) => {
      const res = normalizeMonitorUrl(val);
      if (!res.ok) {
        ctx.addIssue({ code: 'custom', message: res.error });
      }
    }),
    isActive: z.boolean(),
    defaultIntervalSeconds: z
      .number()
      .int({ error: 'defaultIntervalSeconds must be an integer' })
      .min(60, { error: 'defaultIntervalSeconds must be >= 60' })
      .nullable()
      .optional(),
    defaultTimeoutMs: z
      .number()
      .int({ error: 'defaultTimeoutMs must be an integer' })
      .min(100, { error: 'defaultTimeoutMs must be >= 100' })
      .max(60_000, { error: 'defaultTimeoutMs must not exceed 60000' })
      .nullable()
      .optional(),
    clearDefaultIntervalSeconds: z.boolean().optional(),
    clearDefaultTimeoutMs: z.boolean().optional(),
    syncScheduleAnchor: z.boolean().optional(),
    defaultRequestConfig: createRequestConfigSchema({ mode: 'monitor-defaults' })
      .nullable()
      .optional(),
    endpoints: z.array(MonitorRequestFormSchema).optional(),
  })
  .superRefine((val, ctx) => {
    if (val.clearDefaultIntervalSeconds && val.defaultIntervalSeconds != null) {
      ctx.addIssue({
        code: 'custom',
        path: ['defaultIntervalSeconds'],
        message: 'Cannot specify both defaultIntervalSeconds and clearDefaultIntervalSeconds=true',
      });
    }
    if (val.clearDefaultTimeoutMs && val.defaultTimeoutMs != null) {
      ctx.addIssue({
        code: 'custom',
        path: ['defaultTimeoutMs'],
        message: 'Cannot specify both defaultTimeoutMs and clearDefaultTimeoutMs=true',
      });
    }
    if (val.endpoints && val.endpoints.length > 0) {
      checkDuplicateEndpoints(val.endpoints, ctx, ['endpoints']);
    }
  });

export const BatchEndpointsSchema = z
  .object({
    endpoints: z
      .array(MonitorRequestFormSchema)
      .min(1, { error: 'At least one endpoint is required' }),
  })
  .superRefine((val, ctx) => {
    checkDuplicateEndpoints(val.endpoints, ctx, ['endpoints']);
  });

export const DateRangeSchema = z
  .object({
    from: z.string().optional(),
    to: z.string().optional(),
  })
  .superRefine((val, ctx) => {
    const fromTrimmed = val.from?.trim() ?? '';
    const toTrimmed = val.to?.trim() ?? '';

    const fromMs = fromTrimmed ? Date.parse(fromTrimmed) : NaN;
    const toMs = toTrimmed ? Date.parse(toTrimmed) : NaN;

    if (fromTrimmed && !Number.isFinite(fromMs)) {
      ctx.addIssue({
        code: 'custom',
        path: ['from'],
        message: 'Invalid From UTC timestamp',
      });
    }
    if (toTrimmed && !Number.isFinite(toMs)) {
      ctx.addIssue({
        code: 'custom',
        path: ['to'],
        message: 'Invalid To UTC timestamp',
      });
    }
    if (fromTrimmed && toTrimmed && Number.isFinite(fromMs) && Number.isFinite(toMs)) {
      if (fromMs > toMs) {
        ctx.addIssue({
          code: 'custom',
          path: ['from'],
          message: 'from must not be after to',
        });
      }
    }
  });
