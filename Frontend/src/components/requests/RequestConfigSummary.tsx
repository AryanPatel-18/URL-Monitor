import { AUTO_SECRET_HEADERS, REDACTED_VALUE, type RequestConfigView } from '../../types/monitor';
import { utf8Bytes } from '../../lib/validators';
import { cn } from '../../lib/utils';
import { Badge } from '../ui/Surface';

export interface RequestConfigSummaryProps {
  config?: RequestConfigView | null;
  isMonitorDefaults?: boolean;
  inheritsMonitorDefaults?: boolean;
  parentDefaults?: RequestConfigView | null;
  className?: string;
}

function isAutoSecretHeader(name: string): boolean {
  return (AUTO_SECRET_HEADERS as readonly string[]).includes(name.trim().toLowerCase());
}

export function RequestConfigSummary({
  config,
  isMonitorDefaults = false,
  inheritsMonitorDefaults = false,
  parentDefaults = null,
  className,
}: RequestConfigSummaryProps) {
  const headers = config?.headers ?? [];
  const body = isMonitorDefaults ? null : (config?.body ?? null);
  const auth = config?.auth ?? null;
  const assertions = isMonitorDefaults ? null : (config?.assertions ?? null);

  const hasAssertions =
    Boolean(assertions) &&
    ((assertions?.acceptedStatusCodes?.length ?? 0) > 0 ||
      (assertions?.bodyContains?.length ?? 0) > 0 ||
      Object.keys(assertions?.headerEquals ?? {}).length > 0 ||
      (assertions?.jsonPath?.length ?? 0) > 0);

  const hasAnyConfig =
    headers.length > 0 ||
    body !== null ||
    (auth !== null && auth.type !== 'NONE') ||
    hasAssertions;

  if (!config || !hasAnyConfig) {
    return (
      <div
        className={cn(
          'rounded-2xl border border-border bg-well px-md py-md text-[14px] text-muted',
          className,
        )}
      >
        {isMonitorDefaults
          ? 'No shared default headers or auth configured.'
          : 'No custom headers, body, auth, or assertions configured.'}
      </div>
    );
  }

  const parentHeaderMap = new Map(
    (parentDefaults?.headers ?? []).map((h) => [h.name.trim().toLowerCase(), h]),
  );

  return (
    <div className={cn('space-y-md rounded-2xl border border-border bg-well p-md', className)}>
      {headers.length > 0 && (
        <div className="space-y-xs">
          <p className="text-[12px] font-semibold leading-[1.33] text-muted">
            Headers ({headers.length})
          </p>
          <ul className="space-y-xs">
            {headers.map((header, idx) => {
              const normalized = header.name.trim().toLowerCase();
              const parentMatch = parentHeaderMap.get(normalized);
              const isInherited =
                inheritsMonitorDefaults &&
                Boolean(parentMatch) &&
                Boolean(parentMatch?.isSecret) === Boolean(header.isSecret) &&
                (header.isSecret || parentMatch?.value === header.value);
              const isRedacted = header.isSecret || header.value === REDACTED_VALUE;

              return (
                <li
                  key={`${header.name}-${idx}`}
                  className="flex flex-wrap items-center justify-between gap-sm rounded border border-border bg-surface px-sm py-xs"
                >
                  <div className="flex flex-wrap items-center gap-sm">
                    <span className="tabular-telemetry text-[12px] font-semibold text-ink">
                      {header.name}
                    </span>
                    {isAutoSecretHeader(header.name) && (
                      <Badge variant="amber">Auto-Secret (Server Enforced)</Badge>
                    )}
                    {isInherited && (
                      <Badge variant="slate">(Inherited from monitor)</Badge>
                    )}
                  </div>
                  <div>
                    {isRedacted ? (
                      <Badge variant="slate">[Encrypted secret saved]</Badge>
                    ) : (
                      <span className="tabular-telemetry break-all text-[12px] font-normal text-muted">
                        {header.value ?? ''}
                      </span>
                    )}
                  </div>
                </li>
              );
            })}
          </ul>
        </div>
      )}

      {body !== null && (
        <div className="space-y-xs">
          <p className="text-[12px] font-semibold leading-[1.33] text-muted">Request Body</p>
          <div className="rounded border border-border bg-surface p-sm">
            <div className="flex flex-wrap items-center justify-between gap-sm">
              <span className="tabular-telemetry text-[12px] font-semibold text-ink">
                {body.contentType || 'No Content-Type'}
              </span>
              {body.isSecret || body.content === REDACTED_VALUE ? (
                <Badge variant="slate">[Encrypted secret saved]</Badge>
              ) : (
                <span className="tabular-telemetry text-[12px] font-semibold text-muted">
                  {utf8Bytes(body.content ?? '').toLocaleString()} bytes
                </span>
              )}
            </div>
            {!(body.isSecret || body.content === REDACTED_VALUE) && body.content && (
              <pre className="tabular-telemetry mt-xs max-h-28 overflow-auto whitespace-pre-wrap break-all rounded bg-canvas p-xs text-[12px] text-ink">
                {body.content}
              </pre>
            )}
          </div>
        </div>
      )}

      {auth !== null && (
        <div className="space-y-xs">
          <p className="text-[12px] font-semibold leading-[1.33] text-muted">Authentication</p>
          <div className="flex flex-wrap items-center gap-sm rounded border border-border bg-surface px-sm py-xs">
            <Badge variant={auth.type === 'NONE' ? 'slate' : 'accent'}>{auth.type}</Badge>
            {inheritsMonitorDefaults &&
              parentDefaults?.auth &&
              parentDefaults.auth.type === auth.type &&
              auth.type !== 'NONE' && (
                <Badge variant="slate">(Inherited from monitor)</Badge>
              )}
            {auth.type === 'API_KEY' && auth.apiKeyName && (
              <span className="tabular-telemetry text-[12px] font-normal text-ink">
                {auth.apiKeyIn ?? 'HEADER'}: {auth.apiKeyName}
              </span>
            )}
            {(auth.hasCredentials || auth.maskedCredential === REDACTED_VALUE) && (
              <Badge variant="slate">[Encrypted secret saved]</Badge>
            )}
          </div>
        </div>
      )}

      {hasAssertions && assertions && (
        <div className="space-y-xs">
          <p className="text-[12px] font-semibold leading-[1.33] text-muted">Assertions</p>
          <div className="space-y-xs rounded border border-border bg-surface p-sm text-[12px]">
            {(assertions.acceptedStatusCodes?.length ?? 0) > 0 && (
              <div className="flex flex-wrap items-center gap-xs">
                <span className="font-semibold text-muted">Accepted Status Codes:</span>
                {assertions.acceptedStatusCodes?.map((code) => (
                  <Badge key={code} variant="slate" className="tabular-telemetry">
                    {code}
                  </Badge>
                ))}
              </div>
            )}
            {(assertions.bodyContains?.length ?? 0) > 0 && (
              <div className="space-y-xs">
                <span className="font-semibold text-muted">Body Contains:</span>
                <div className="flex flex-wrap gap-xs">
                  {assertions.bodyContains?.map((fragment, idx) => (
                    <Badge key={`${fragment}-${idx}`} variant="slate" className="tabular-telemetry">
                      {fragment}
                    </Badge>
                  ))}
                </div>
              </div>
            )}
            {Object.keys(assertions.headerEquals ?? {}).length > 0 && (
              <div className="space-y-xs">
                <span className="font-semibold text-muted">Header Equals:</span>
                <ul className="space-y-xs">
                  {Object.entries(assertions.headerEquals ?? {}).map(([k, v]) => (
                    <li key={k} className="tabular-telemetry text-ink">
                      {k}: {v}
                    </li>
                  ))}
                </ul>
              </div>
            )}
            {(assertions.jsonPath?.length ?? 0) > 0 && (
              <div className="space-y-xs">
                <span className="font-semibold text-muted">JSONPath Rules:</span>
                <ul className="space-y-xs">
                  {assertions.jsonPath?.map((jp, idx) => (
                    <li key={`${jp.path}-${idx}`} className="tabular-telemetry text-ink">
                      {jp.path} {jp.op}
                      {jp.op !== 'EXISTS' && jp.op !== 'NOT_EXISTS'
                        ? ` ${JSON.stringify(jp.expected)}`
                        : ''}
                    </li>
                  ))}
                </ul>
              </div>
            )}
          </div>
        </div>
      )}
    </div>
  );
}
