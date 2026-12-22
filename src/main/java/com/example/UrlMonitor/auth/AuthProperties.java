package com.example.UrlMonitor.auth;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.Arrays;
import java.util.List;

/**
 * Configuration properties for authentication, JWT issuance/validation, email verification TTLs (A-JWT),
 * and Google OAuth 2.0 Authorization Code + PKCE settings (Phase 10).
 */
@ConfigurationProperties(prefix = "monitor.auth")
public class AuthProperties {

    private Jwt jwt = new Jwt();
    private EmailVerification emailVerification = new EmailVerification();
    private Google google = new Google();

    public Jwt getJwt() {
        return jwt;
    }

    public void setJwt(Jwt jwt) {
        this.jwt = jwt == null ? new Jwt() : jwt;
    }

    public EmailVerification getEmailVerification() {
        return emailVerification;
    }

    public void setEmailVerification(EmailVerification emailVerification) {
        this.emailVerification = emailVerification == null ? new EmailVerification() : emailVerification;
    }

    public Google getGoogle() {
        return google;
    }

    public void setGoogle(Google google) {
        this.google = google == null ? new Google() : google;
    }

    public static class Jwt {
        private String secret = "";
        private long expirationSeconds = 1800L;
        private String issuer = "monitor-urls";

        public String getSecret() {
            return secret;
        }

        public void setSecret(String secret) {
            this.secret = secret == null ? "" : secret;
        }

        public long getExpirationSeconds() {
            return expirationSeconds;
        }

        public void setExpirationSeconds(long expirationSeconds) {
            this.expirationSeconds = expirationSeconds > 0 ? expirationSeconds : 1800L;
        }

        public String getIssuer() {
            return issuer;
        }

        public void setIssuer(String issuer) {
            this.issuer = (issuer == null || issuer.isBlank()) ? "monitor-urls" : issuer.trim();
        }
    }

    public static class EmailVerification {
        private long ttlSeconds = 3600L;

        public long getTtlSeconds() {
            return ttlSeconds;
        }

        public void setTtlSeconds(long ttlSeconds) {
            this.ttlSeconds = ttlSeconds > 0 ? ttlSeconds : 3600L;
        }
    }

    public static class Google {
        public static final String DEFAULT_TOKEN_URI = "https://oauth2.googleapis.com/token";
        public static final String DEFAULT_JWKS_URI = "https://www.googleapis.com/oauth2/v3/certs";
        public static final List<String> DEFAULT_ALLOWED_ISSUERS =
                List.of("https://accounts.google.com", "accounts.google.com");
        public static final int DEFAULT_CONNECT_TIMEOUT_MS = 5000;
        public static final int DEFAULT_REQUEST_TIMEOUT_MS = 10000;

        private boolean enabled = false;
        private String clientId = "";
        private String clientSecret = "";
        private List<String> allowedRedirectUris = List.of();
        private String tokenUri = DEFAULT_TOKEN_URI;
        private String jwksUri = DEFAULT_JWKS_URI;
        private List<String> allowedIssuers = DEFAULT_ALLOWED_ISSUERS;
        private int connectTimeoutMs = DEFAULT_CONNECT_TIMEOUT_MS;
        private int requestTimeoutMs = DEFAULT_REQUEST_TIMEOUT_MS;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getClientId() {
            return clientId;
        }

        public void setClientId(String clientId) {
            this.clientId = clientId == null ? "" : clientId.trim();
        }

        public String getClientSecret() {
            return clientSecret;
        }

        public void setClientSecret(String clientSecret) {
            this.clientSecret = clientSecret == null ? "" : clientSecret.trim();
        }

        public List<String> getAllowedRedirectUris() {
            return allowedRedirectUris;
        }

        public void setAllowedRedirectUris(List<String> allowedRedirectUris) {
            this.allowedRedirectUris = normalizeList(allowedRedirectUris, List.of());
        }

        public String getTokenUri() {
            return tokenUri;
        }

        public void setTokenUri(String tokenUri) {
            this.tokenUri = (tokenUri == null || tokenUri.isBlank()) ? DEFAULT_TOKEN_URI : tokenUri.trim();
        }

        public String getJwksUri() {
            return jwksUri;
        }

        public void setJwksUri(String jwksUri) {
            this.jwksUri = (jwksUri == null || jwksUri.isBlank()) ? DEFAULT_JWKS_URI : jwksUri.trim();
        }

        public List<String> getAllowedIssuers() {
            return allowedIssuers;
        }

        public void setAllowedIssuers(List<String> allowedIssuers) {
            this.allowedIssuers = normalizeList(allowedIssuers, DEFAULT_ALLOWED_ISSUERS);
        }

        public int getConnectTimeoutMs() {
            return connectTimeoutMs;
        }

        public void setConnectTimeoutMs(int connectTimeoutMs) {
            this.connectTimeoutMs = connectTimeoutMs > 0 ? connectTimeoutMs : DEFAULT_CONNECT_TIMEOUT_MS;
        }

        public int getRequestTimeoutMs() {
            return requestTimeoutMs;
        }

        public void setRequestTimeoutMs(int requestTimeoutMs) {
            this.requestTimeoutMs = requestTimeoutMs > 0 ? requestTimeoutMs : DEFAULT_REQUEST_TIMEOUT_MS;
        }

        public boolean isConfigured() {
            return enabled
                    && !clientId.isBlank()
                    && !clientSecret.isBlank()
                    && !allowedRedirectUris.isEmpty();
        }

        private static List<String> normalizeList(List<String> values, List<String> fallback) {
            if (values == null) {
                return fallback;
            }
            List<String> normalized = values.stream()
                    .filter(s -> s != null && !s.isBlank())
                    .flatMap(s -> Arrays.stream(s.split(",")))
                    .map(String::trim)
                    .filter(s -> !s.isEmpty())
                    .distinct()
                    .toList();
            return normalized.isEmpty() ? fallback : List.copyOf(normalized);
        }

        @Override
        public String toString() {
            return "Google{enabled=" + enabled
                    + ", clientIdConfigured=" + !clientId.isBlank()
                    + ", clientSecret=***"
                    + ", allowedRedirectUrisCount=" + allowedRedirectUris.size()
                    + ", tokenUri=" + tokenUri
                    + ", jwksUri=" + jwksUri
                    + '}';
        }
    }
}
