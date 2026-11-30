package com.example.UrlMonitor.auth;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration properties for authentication, JWT issuance/validation, and email verification TTLs (A-JWT).
 */
@ConfigurationProperties(prefix = "monitor.auth")
public class AuthProperties {

    private Jwt jwt = new Jwt();
    private EmailVerification emailVerification = new EmailVerification();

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
}
