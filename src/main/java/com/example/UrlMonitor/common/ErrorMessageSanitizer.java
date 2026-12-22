package com.example.UrlMonitor.common;

import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Shared error-message sanitizer that collapses newlines, redacts literal secret values,
 * strips URL query/userinfo credentials and HTTP auth scheme/header tokens, and bounds length.
 */
public final class ErrorMessageSanitizer {

    public static final int MAX_ERROR_MESSAGE_LENGTH = 1000;
    public static final int MIN_LITERAL_SECRET_LENGTH = 4;

    private static final Pattern URL_QUERY_PATTERN =
            Pattern.compile("(https?://[^\\s?#]+)\\?[^\\s#]*");
    private static final Pattern URL_USERINFO_PATTERN =
            Pattern.compile("(https?://)[^\\s/@]+@");
    private static final Pattern AUTH_SCHEME_TOKEN_PATTERN =
            Pattern.compile("(?i)\\b(Bearer|Basic)\\s+[A-Za-z0-9._~+/=-]+");
    private static final Pattern AUTH_HEADER_PATTERN =
            Pattern.compile("(?i)\\b(x-api-key|authorization)\\s*([:=])\\s*(?!Bearer\\b|Basic\\b)[^\\s,;]+");
    private static final Pattern GENERAL_EMAIL_PATTERN = Pattern.compile(
            "(?<![A-Za-z0-9._%+-])[A-Za-z0-9._%+-]{1,64}@(?:[A-Za-z0-9-]{1,63}\\.){1,10}[A-Za-z]{2,24}\\b");

    private ErrorMessageSanitizer() {
    }

    public static String sanitize(String rawMessage, List<String> secretsToRedact) {
        if (rawMessage == null) {
            return null;
        }
        String sanitized = rawMessage.replace('\r', ' ').replace('\n', ' ').trim();
        if (secretsToRedact != null && !secretsToRedact.isEmpty()) {
            List<String> orderedSecrets = secretsToRedact.stream()
                    .filter(s -> s != null && s.length() >= MIN_LITERAL_SECRET_LENGTH)
                    .sorted(Comparator.comparingInt(String::length).reversed())
                    .toList();
            for (String secret : orderedSecrets) {
                sanitized = sanitized.replace(secret, "[REDACTED]");
            }
        }
        sanitized = URL_QUERY_PATTERN.matcher(sanitized).replaceAll("$1?[REDACTED]");
        sanitized = URL_USERINFO_PATTERN.matcher(sanitized).replaceAll("$1[REDACTED]@");
        sanitized = AUTH_SCHEME_TOKEN_PATTERN.matcher(sanitized).replaceAll("$1 [REDACTED]");
        sanitized = AUTH_HEADER_PATTERN.matcher(sanitized).replaceAll("$1$2 [REDACTED]");
        if (sanitized.length() > MAX_ERROR_MESSAGE_LENGTH) {
            sanitized = sanitized.substring(0, MAX_ERROR_MESSAGE_LENGTH);
        }
        return sanitized;
    }

    /**
     * Sanitizes an error message while also redacting literal email addresses (case-insensitively)
     * and any remaining RFC-like email addresses.
     */
    public static String sanitizeWithEmailRedaction(
            String rawMessage,
            List<String> secretsToRedact,
            List<String> emailsToRedact) {
        if (rawMessage == null) {
            return null;
        }
        String working = rawMessage;
        if (emailsToRedact != null && !emailsToRedact.isEmpty()) {
            List<String> orderedEmails = emailsToRedact.stream()
                    .filter(Objects::nonNull)
                    .map(String::trim)
                    .filter(s -> s.length() >= MIN_LITERAL_SECRET_LENGTH)
                    .distinct()
                    .sorted(Comparator.comparingInt(String::length).reversed())
                    .toList();
            for (String email : orderedEmails) {
                working = Pattern.compile(Pattern.quote(email), Pattern.CASE_INSENSITIVE)
                        .matcher(working)
                        .replaceAll(Matcher.quoteReplacement("[REDACTED]"));
            }
        }
        String sanitized = sanitize(working, secretsToRedact);
        if (sanitized == null) {
            return null;
        }
        sanitized = GENERAL_EMAIL_PATTERN.matcher(sanitized).replaceAll("[REDACTED]");
        if (sanitized.length() > MAX_ERROR_MESSAGE_LENGTH) {
            sanitized = sanitized.substring(0, MAX_ERROR_MESSAGE_LENGTH);
        }
        return sanitized;
    }
}
