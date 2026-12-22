package com.example.UrlMonitor.auth;

import com.example.UrlMonitor.common.ErrorMessageSanitizer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Outbound HTTPS client for Google OAuth 2.0 token exchange and JWKS retrieval using JDK 25 {@link HttpClient}.
 */
public interface GoogleOAuthClient {

    /**
     * Exchanges an authorization code and PKCE {@code code_verifier} for Google's signed {@code id_token}.
     */
    String exchangeCodeForIdToken(String code, String redirectUri, String codeVerifier);

    /**
     * Fetches Google's current public JWKS JSON document along with its cache TTL in seconds.
     */
    JwksResponse fetchJwks();

    /**
     * Raw JWKS response payload paired with parsed {@code Cache-Control: max-age} seconds.
     */
    record JwksResponse(String body, long maxAgeSeconds) {
    }

    @Component
    @Profile("!test")
    class JdkGoogleOAuthClient implements GoogleOAuthClient {

        private static final Logger log = LoggerFactory.getLogger(JdkGoogleOAuthClient.class);
        private static final Pattern MAX_AGE_PATTERN =
                Pattern.compile("(?i)(?:^|,)\\s*max-age\\s*=\\s*\"?(\\d+)\"?");
        private static final Pattern NO_CACHE_OR_STORE_PATTERN =
                Pattern.compile("(?i)(?:^|,)\\s*(?:no-store|no-cache)(?:\\s*=|,|$)");
        static final int MAX_TOKEN_RESPONSE_BYTES = 64 * 1024;
        static final int MAX_JWKS_RESPONSE_BYTES = 256 * 1024;

        private final AuthProperties authProperties;
        private final HttpClient httpClient;
        private final ObjectMapper objectMapper;

        @Autowired
        public JdkGoogleOAuthClient(
                AuthProperties authProperties,
                ObjectProvider<ObjectMapper> objectMapperProvider) {
            this(
                    authProperties,
                    buildHttpClient(authProperties),
                    objectMapperProvider.getIfAvailable(() -> JsonMapper.builder().build()));
        }

        public JdkGoogleOAuthClient(
                AuthProperties authProperties,
                HttpClient httpClient,
                ObjectMapper objectMapper) {
            this.authProperties = Objects.requireNonNull(authProperties, "authProperties must not be null");
            this.httpClient = Objects.requireNonNull(httpClient, "httpClient must not be null");
            this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
        }

        private static HttpClient buildHttpClient(AuthProperties authProperties) {
            AuthProperties.Google google = Objects.requireNonNull(authProperties, "authProperties must not be null")
                    .getGoogle();
            return HttpClient.newBuilder()
                    .connectTimeout(Duration.ofMillis(google.getConnectTimeoutMs()))
                    .followRedirects(HttpClient.Redirect.NEVER)
                    .build();
        }

        @Override
        public String exchangeCodeForIdToken(String code, String redirectUri, String codeVerifier) {
            AuthProperties.Google google = authProperties.getGoogle();
            String clientId = google.getClientId();
            String clientSecret = google.getClientSecret();
            List<String> secretsToRedact = Stream.of(
                            code,
                            code == null ? null : urlEncode(code),
                            codeVerifier,
                            codeVerifier == null ? null : urlEncode(codeVerifier),
                            clientSecret,
                            clientSecret == null ? null : urlEncode(clientSecret))
                    .filter(s -> s != null && !s.isBlank())
                    .distinct()
                    .toList();

            String formBody = "grant_type=authorization_code"
                    + "&code=" + urlEncode(code)
                    + "&client_id=" + urlEncode(clientId)
                    + "&client_secret=" + urlEncode(clientSecret)
                    + "&redirect_uri=" + urlEncode(redirectUri)
                    + "&code_verifier=" + urlEncode(codeVerifier);

            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(google.getTokenUri()))
                    .timeout(Duration.ofMillis(google.getRequestTimeoutMs()))
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .header("Accept", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(formBody, StandardCharsets.UTF_8))
                    .build();

            int status;
            String responseBody;
            try {
                HttpResponse<InputStream> response =
                        httpClient.send(request, HttpResponse.BodyHandlers.ofInputStream());
                status = response.statusCode();
                try (InputStream is = response.body()) {
                    responseBody = readBoundedUtf8(is, MAX_TOKEN_RESPONSE_BYTES);
                }
            } catch (AuthException ex) {
                throw ex;
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                log.warn("Google OAuth token exchange interrupted");
                throw new AuthException(HttpStatus.BAD_GATEWAY, "Google authentication service unavailable");
            } catch (IOException | RuntimeException ex) {
                String sanitized = ErrorMessageSanitizer.sanitizeWithEmailRedaction(
                        ex.getMessage(), secretsToRedact, List.of());
                log.warn("Google OAuth token exchange failed: {}", sanitized);
                throw new AuthException(HttpStatus.BAD_GATEWAY, "Google authentication service unavailable");
            }

            if (status == 200) {
                return extractIdToken(responseBody, secretsToRedact);
            }

            String errorCode = extractErrorCode(responseBody, secretsToRedact);
            if (status == 400 || status == 401 || "invalid_grant".equals(errorCode)) {
                log.warn("Google OAuth token exchange rejected with HTTP status={} error={}", status, errorCode);
                throw new AuthException(HttpStatus.UNAUTHORIZED, "Google authorization code exchange failed");
            }

            log.warn("Google OAuth token endpoint returned unexpected HTTP status={} error={}", status, errorCode);
            throw new AuthException(HttpStatus.BAD_GATEWAY, "Google authentication service unavailable");
        }

        @Override
        public JwksResponse fetchJwks() {
            AuthProperties.Google google = authProperties.getGoogle();
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(google.getJwksUri()))
                    .timeout(Duration.ofMillis(google.getRequestTimeoutMs()))
                    .header("Accept", "application/json")
                    .GET()
                    .build();

            int status;
            String responseBody;
            long maxAgeSeconds;
            try {
                HttpResponse<InputStream> response =
                        httpClient.send(request, HttpResponse.BodyHandlers.ofInputStream());
                status = response.statusCode();
                maxAgeSeconds = parseMaxAgeSeconds(response.headers().firstValue("Cache-Control").orElse(null));
                try (InputStream is = response.body()) {
                    if (status != 200) {
                        log.warn("Google JWKS endpoint returned HTTP status={}", status);
                        throw new AuthException(HttpStatus.BAD_GATEWAY, "Google certificate service unavailable");
                    }
                    responseBody = readBoundedUtf8(is, MAX_JWKS_RESPONSE_BYTES);
                }
            } catch (AuthException ex) {
                throw ex;
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                log.warn("Google JWKS fetch interrupted");
                throw new AuthException(HttpStatus.BAD_GATEWAY, "Google certificate service unavailable");
            } catch (IOException | RuntimeException ex) {
                List<String> secretsToRedact = Stream.of(google.getClientSecret())
                        .filter(s -> s != null && !s.isBlank())
                        .toList();
                String sanitized = ErrorMessageSanitizer.sanitizeWithEmailRedaction(
                        ex.getMessage(), secretsToRedact, List.of());
                log.warn("Google JWKS fetch failed: {}", sanitized);
                throw new AuthException(HttpStatus.BAD_GATEWAY, "Google certificate service unavailable");
            }

            if (responseBody == null || responseBody.isBlank()) {
                log.warn("Google JWKS endpoint returned HTTP status={} with empty body", status);
                throw new AuthException(HttpStatus.BAD_GATEWAY, "Google certificate service unavailable");
            }

            return new JwksResponse(responseBody, maxAgeSeconds);
        }

        private static String readBoundedUtf8(InputStream body, int maxBytes) throws IOException {
            if (body == null) {
                return "";
            }
            byte[] data = body.readNBytes(maxBytes + 1);
            if (data.length > maxBytes) {
                throw new AuthException(HttpStatus.BAD_GATEWAY, "Google response exceeded maximum allowed size");
            }
            return new String(data, StandardCharsets.UTF_8);
        }

        private String extractIdToken(String responseBody, List<String> secretsToRedact) {
            if (responseBody == null || responseBody.isBlank()) {
                throw new AuthException(HttpStatus.BAD_GATEWAY, "Google token response was empty");
            }
            try {
                JsonNode root = objectMapper.readTree(responseBody);
                JsonNode idTokenNode = root.path("id_token");
                if (idTokenNode.isString() && !idTokenNode.asString().isBlank()) {
                    return idTokenNode.asString();
                }
                log.warn("Google token response did not include an id_token");
                throw new AuthException(HttpStatus.BAD_GATEWAY, "Google token response did not include an id_token");
            } catch (AuthException ex) {
                throw ex;
            } catch (RuntimeException ex) {
                String sanitized = ErrorMessageSanitizer.sanitizeWithEmailRedaction(
                        ex.getMessage(), secretsToRedact, List.of());
                log.warn("Failed to parse Google token response: {}", sanitized);
                throw new AuthException(HttpStatus.BAD_GATEWAY, "Google authentication service returned an invalid response");
            }
        }

        private String extractErrorCode(String responseBody, List<String> secretsToRedact) {
            if (responseBody == null || responseBody.isBlank()) {
                return "unknown";
            }
            try {
                JsonNode root = objectMapper.readTree(responseBody);
                JsonNode errorNode = root.path("error");
                if (errorNode.isString() && !errorNode.asString().isBlank()) {
                    return ErrorMessageSanitizer.sanitizeWithEmailRedaction(
                            errorNode.asString(), secretsToRedact, List.of());
                }
            } catch (RuntimeException ignored) {
                // Deliberately ignore malformed upstream error body and never log raw body content.
            }
            return "unknown";
        }

        static long parseMaxAgeSeconds(String cacheControlHeader) {
            if (cacheControlHeader == null || cacheControlHeader.isBlank()) {
                return -1L;
            }
            if (NO_CACHE_OR_STORE_PATTERN.matcher(cacheControlHeader).find()) {
                return 0L;
            }
            Matcher matcher = MAX_AGE_PATTERN.matcher(cacheControlHeader);
            if (!matcher.find()) {
                return -1L;
            }
            try {
                return Long.parseLong(matcher.group(1));
            } catch (NumberFormatException ex) {
                return -1L;
            }
        }

        private static String urlEncode(String value) {
            return URLEncoder.encode(value == null ? "" : value, StandardCharsets.UTF_8);
        }
    }
}
