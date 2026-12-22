package com.example.UrlMonitor.notification;

import com.example.UrlMonitor.common.ErrorMessageSanitizer;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Email delivery abstraction for incident open/recovery notifications (Phase 6: N-1, N-2, N-3).
 */
public interface EmailSender {

    int MAX_SUBJECT_LENGTH = 255;

    Pattern CONTROL_CHARS_PATTERN = Pattern.compile("[\\u0000-\\u001F\\u007F]");
    Pattern FALLBACK_USERINFO_PATTERN = Pattern.compile("(?i)^([a-z][a-z0-9+.-]*://)[^/]+@");
    Pattern FALLBACK_QUERY_FRAGMENT_PATTERN = Pattern.compile("[?#].*$");
    Pattern GENERAL_EMAIL_PATTERN = Pattern.compile(
            "(?<![A-Za-z0-9._%+-])[A-Za-z0-9._%+-]{1,64}@(?:[A-Za-z0-9-]{1,63}\\.){1,10}[A-Za-z]{2,24}\\b");

    EmailDeliveryResult send(NotificationContext context);

    /**
     * Immutable notification payload assembled from {@code NotificationEvent} and PostgreSQL metadata.
     */
    record NotificationContext(
            UUID eventId,
            UUID incidentId,
            UUID monitorRequestId,
            UUID userId,
            String notificationType,
            Instant occurredAt,
            Integer failureCount,
            String recipientEmail,
            boolean emailVerified,
            String monitorName,
            String monitorUrl,
            String requestName,
            String requestPath,
            String requestMethod,
            Instant incidentStartedAt,
            Instant incidentResolvedAt,
            int incidentFailureCount
    ) {
        public NotificationContext {
            Objects.requireNonNull(eventId, "eventId must not be null");
            Objects.requireNonNull(incidentId, "incidentId must not be null");
            Objects.requireNonNull(monitorRequestId, "monitorRequestId must not be null");
            Objects.requireNonNull(userId, "userId must not be null");
            if (notificationType == null || notificationType.isBlank()) {
                throw new IllegalArgumentException("notificationType must not be blank");
            }
            Objects.requireNonNull(occurredAt, "occurredAt must not be null");
            if (incidentFailureCount < 0) {
                incidentFailureCount = 0;
            }
        }

        /**
         * Returns a non-negative failure count, falling back to {@code incidentFailureCount}
         * when {@code NotificationEvent.failureCount} is {@code null}.
         */
        public int effectiveFailureCount() {
            return failureCount != null ? Math.max(0, failureCount) : Math.max(0, incidentFailureCount);
        }
    }

    /**
     * Outcome of a single {@link EmailSender#send(NotificationContext)} attempt.
     */
    record EmailDeliveryResult(
            boolean sent,
            boolean retryable,
            String reasonCode,
            String errorMessage
    ) {
        public static EmailDeliveryResult success() {
            return new EmailDeliveryResult(true, false, "sent", null);
        }

        public static EmailDeliveryResult retryableFailure(String reasonCode, String errorMessage) {
            return new EmailDeliveryResult(false, true, reasonCode, errorMessage);
        }

        public static EmailDeliveryResult permanentFailure(String reasonCode, String errorMessage) {
            return new EmailDeliveryResult(false, false, reasonCode, errorMessage);
        }
    }

    /**
     * Removes {@code \r}, {@code \n}, {@code \0}, and ASCII control characters from user-controlled text.
     */
    static String sanitizeControlChars(String value) {
        if (value == null) {
            return "";
        }
        return CONTROL_CHARS_PATTERN.matcher(value).replaceAll("").trim();
    }

    /**
     * Combines {@code monitorUrl} and {@code requestPath} into a display target while stripping
     * {@code userinfo@}, {@code ?query}, and {@code #fragment} components.
     */
    static String sanitizeDisplayUrl(String monitorUrl, String requestPath) {
        String cleanBase = sanitizeControlChars(monitorUrl);
        String cleanPath = stripQueryAndFragment(sanitizeControlChars(requestPath));

        if (cleanBase.isEmpty()) {
            return cleanPath.isEmpty() ? "(unknown target)" : cleanPath;
        }

        try {
            URI parsed = URI.create(cleanBase);
            if (parsed.getScheme() != null && parsed.getHost() != null) {
                String basePath = parsed.getRawPath() == null ? "" : parsed.getRawPath();
                String combinedPath = joinPaths(basePath, cleanPath);
                String portPart = parsed.getPort() != -1 ? ":" + parsed.getPort() : "";
                return sanitizeControlChars(parsed.getScheme() + "://" + parsed.getHost() + portPart + combinedPath);
            }
        } catch (IllegalArgumentException ignored) {
            // Fall through to regex sanitization when monitorUrl is malformed.
        }

        String withoutQueryFrag = FALLBACK_QUERY_FRAGMENT_PATTERN.matcher(cleanBase).replaceAll("");
        String regexBase = FALLBACK_USERINFO_PATTERN.matcher(withoutQueryFrag).replaceAll("$1");
        if (cleanPath.isEmpty()) {
            return regexBase;
        }
        if (regexBase.endsWith("/") && cleanPath.startsWith("/")) {
            return regexBase + cleanPath.substring(1);
        }
        if (!regexBase.endsWith("/") && !cleanPath.startsWith("/")) {
            return regexBase + "/" + cleanPath;
        }
        return regexBase + cleanPath;
    }

    /**
     * Sanitizes error messages by redacting case-insensitive PII/address literals, delegating
     * case-sensitive secrets and URL/header credential masking to {@link ErrorMessageSanitizer},
     * and redacting any remaining email addresses matched by {@link #GENERAL_EMAIL_PATTERN}.
     */
    static String sanitizeErrorMessage(
            String rawMessage,
            String fallbackMessage,
            List<String> caseSensitiveSecrets,
            List<String> caseInsensitiveLiterals) {
        String effectiveFallback = (fallbackMessage != null && !fallbackMessage.isBlank())
                ? fallbackMessage
                : "unknown error";
        if (rawMessage == null || rawMessage.isBlank()) {
            return effectiveFallback;
        }

        String working = rawMessage.replace("\0", "");
        if (caseInsensitiveLiterals != null && !caseInsensitiveLiterals.isEmpty()) {
            List<String> orderedLiterals = caseInsensitiveLiterals.stream()
                    .filter(Objects::nonNull)
                    .map(String::trim)
                    .filter(s -> s.length() >= ErrorMessageSanitizer.MIN_LITERAL_SECRET_LENGTH)
                    .distinct()
                    .sorted(Comparator.comparingInt(String::length).reversed())
                    .toList();
            for (String literal : orderedLiterals) {
                working = Pattern.compile(Pattern.quote(literal), Pattern.CASE_INSENSITIVE)
                        .matcher(working)
                        .replaceAll(Matcher.quoteReplacement("[REDACTED]"));
            }
        }

        String sanitized = ErrorMessageSanitizer.sanitize(working, caseSensitiveSecrets);
        if (sanitized == null || sanitized.isBlank()) {
            return effectiveFallback;
        }

        sanitized = GENERAL_EMAIL_PATTERN.matcher(sanitized).replaceAll("[REDACTED]");
        if (sanitized.length() > ErrorMessageSanitizer.MAX_ERROR_MESSAGE_LENGTH) {
            sanitized = sanitized.substring(0, ErrorMessageSanitizer.MAX_ERROR_MESSAGE_LENGTH);
        }
        String cleaned = sanitized.replace("\0", "").trim();
        return cleaned.isEmpty() ? effectiveFallback : cleaned;
    }

    /**
     * Formats a CRLF-safe email subject capped at {@value #MAX_SUBJECT_LENGTH} characters.
     */
    static String formatSubject(NotificationContext context) {
        Objects.requireNonNull(context, "context must not be null");
        String monitorName = sanitizeControlChars(context.monitorName());
        if (monitorName.isEmpty()) {
            monitorName = "Monitor";
        }
        String requestName = sanitizeControlChars(context.requestName());
        if (requestName.isEmpty()) {
            requestName = "Endpoint";
        }

        String prefix = NotificationLog.TYPE_INCIDENT_RESOLVED.equals(context.notificationType())
                ? "[RESOLVED] Monitor Recovered: "
                : "[ALERT] Monitor Down: ";
        String subject = sanitizeControlChars(prefix + monitorName + " - " + requestName);
        if (subject.length() > MAX_SUBJECT_LENGTH) {
            return subject.substring(0, MAX_SUBJECT_LENGTH);
        }
        return subject;
    }

    /**
     * Formats a CRLF-safe plain-text notification body using UTC ISO-8601 timestamps and
     * null-guarded outage duration calculation.
     */
    static String formatBody(NotificationContext context) {
        Objects.requireNonNull(context, "context must not be null");
        String monitorName = sanitizeControlChars(context.monitorName());
        if (monitorName.isEmpty()) {
            monitorName = "Monitor";
        }
        String requestName = sanitizeControlChars(context.requestName());
        if (requestName.isEmpty()) {
            requestName = "Endpoint";
        }
        String requestMethod = sanitizeControlChars(context.requestMethod());
        String target = sanitizeDisplayUrl(context.monitorUrl(), context.requestPath());
        Instant startedAt = context.incidentStartedAt() != null ? context.incidentStartedAt() : context.occurredAt();
        Instant resolvedAt = context.incidentResolvedAt() != null ? context.incidentResolvedAt() : context.occurredAt();

        StringBuilder body = new StringBuilder();
        if (NotificationLog.TYPE_INCIDENT_RESOLVED.equals(context.notificationType())) {
            Duration rawDuration = Duration.between(startedAt, resolvedAt);
            Duration outageDuration = rawDuration.isNegative() ? Duration.ZERO : rawDuration;
            body.append("Monitor URLs Incident Resolved\n\n")
                    .append("Monitor: ").append(monitorName).append('\n')
                    .append("Endpoint: ").append(formatEndpointLabel(requestMethod, requestName)).append('\n')
                    .append("Target: ").append(target).append('\n')
                    .append("Failure Count: ").append(context.effectiveFailureCount()).append('\n')
                    .append("Started At (UTC): ").append(startedAt).append('\n')
                    .append("Resolved At (UTC): ").append(resolvedAt).append('\n')
                    .append("Outage Duration: ").append(formatDuration(outageDuration)).append('\n')
                    .append("Occurred At (UTC): ").append(context.occurredAt()).append('\n');
        } else {
            body.append("Monitor URLs Incident Opened\n\n")
                    .append("Monitor: ").append(monitorName).append('\n')
                    .append("Endpoint: ").append(formatEndpointLabel(requestMethod, requestName)).append('\n')
                    .append("Target: ").append(target).append('\n')
                    .append("Failure Count: ").append(context.effectiveFailureCount()).append('\n')
                    .append("Started At (UTC): ").append(startedAt).append('\n')
                    .append("Occurred At (UTC): ").append(context.occurredAt()).append('\n');
        }

        body.append("Incident ID: ").append(context.incidentId()).append('\n')
                .append("Monitor Request ID: ").append(context.monitorRequestId());
        return body.toString();
    }

    private static String stripQueryAndFragment(String path) {
        if (path == null || path.isEmpty()) {
            return "";
        }
        return FALLBACK_QUERY_FRAGMENT_PATTERN.matcher(path).replaceAll("");
    }

    private static String joinPaths(String basePath, String requestPath) {
        String normalizedBase = basePath == null ? "" : basePath;
        String normalizedRequest = requestPath == null ? "" : requestPath;
        if (normalizedRequest.isEmpty()) {
            return normalizedBase;
        }
        if (normalizedBase.isEmpty() || "/".equals(normalizedBase)) {
            return normalizedRequest.startsWith("/") ? normalizedRequest : "/" + normalizedRequest;
        }
        if ("/".equals(normalizedRequest)) {
            return normalizedBase.endsWith("/") ? normalizedBase : normalizedBase + "/";
        }
        if (normalizedBase.endsWith("/") && normalizedRequest.startsWith("/")) {
            return normalizedBase + normalizedRequest.substring(1);
        }
        if (!normalizedBase.endsWith("/") && !normalizedRequest.startsWith("/")) {
            return normalizedBase + "/" + normalizedRequest;
        }
        return normalizedBase + normalizedRequest;
    }

    private static String formatEndpointLabel(String method, String requestName) {
        return method.isEmpty() ? requestName : method + " " + requestName;
    }

    private static String formatDuration(Duration duration) {
        long totalSeconds = Math.max(0L, duration.toSeconds());
        long hours = totalSeconds / 3600L;
        long minutes = (totalSeconds % 3600L) / 60L;
        long seconds = totalSeconds % 60L;
        if (hours > 0L) {
            return hours + "h " + minutes + "m " + seconds + "s";
        }
        if (minutes > 0L) {
            return minutes + "m " + seconds + "s";
        }
        return seconds + "s";
    }
}
