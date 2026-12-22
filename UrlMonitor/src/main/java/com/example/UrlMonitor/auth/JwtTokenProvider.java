package com.example.UrlMonitor.auth;

import io.jsonwebtoken.Claims;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import javax.crypto.SecretKey;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.Base64;
import java.util.Date;
import java.util.Objects;
import java.util.UUID;

/**
 * Stateless HS256 JWT token issuer and validator using {@code jjwt} 0.13.0 (A-JWT).
 *
 * <p>Signing keys are validated lazily when issuing or parsing tokens so test profiles that
 * leave {@code monitor.auth.jwt.secret} blank can still boot the application context.
 */
@Component
public class JwtTokenProvider {

    private static final int MIN_SECRET_BYTES = 32;

    private final AuthProperties authProperties;
    private final Clock clock;

    @Autowired
    public JwtTokenProvider(AuthProperties authProperties) {
        this(authProperties, Clock.systemUTC());
    }

    public JwtTokenProvider(AuthProperties authProperties, Clock clock) {
        this.authProperties = Objects.requireNonNull(authProperties, "authProperties must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    public record JwtPrincipal(UUID userId, String email) {
    }

    public String generateToken(UUID userId, String email) {
        Objects.requireNonNull(userId, "userId must not be null");
        if (email == null || email.isBlank()) {
            throw new IllegalArgumentException("email must not be blank");
        }

        SecretKey key = requireSigningKey();
        Instant now = clock.instant();
        long expirationSeconds = getExpirationSeconds();
        Instant expiresAt = now.plusSeconds(expirationSeconds);

        return Jwts.builder()
                .issuer(authProperties.getJwt().getIssuer())
                .subject(userId.toString())
                .claim("email", email)
                .issuedAt(Date.from(now))
                .expiration(Date.from(expiresAt))
                .signWith(key, Jwts.SIG.HS256)
                .compact();
    }

    public JwtPrincipal parseAndValidate(String token) {
        if (token == null || token.isBlank()) {
            throw new JwtException("JWT token must not be blank");
        }

        SecretKey key = requireSigningKey();
        Claims claims = Jwts.parser()
                .verifyWith(key)
                .requireIssuer(authProperties.getJwt().getIssuer())
                .clock(() -> Date.from(clock.instant()))
                .build()
                .parseSignedClaims(token)
                .getPayload();

        String subject = claims.getSubject();
        if (subject == null || subject.isBlank()) {
            throw new JwtException("JWT subject is missing");
        }

        UUID userId;
        try {
            userId = UUID.fromString(subject);
        } catch (IllegalArgumentException ex) {
            throw new JwtException("JWT subject is not a valid UUID", ex);
        }

        String email = claims.get("email", String.class);
        if (email == null || email.isBlank()) {
            throw new JwtException("JWT email claim is missing");
        }

        return new JwtPrincipal(userId, email);
    }

    public long getExpirationSeconds() {
        return authProperties.getJwt().getExpirationSeconds();
    }

    private SecretKey requireSigningKey() {
        String rawSecret = authProperties.getJwt().getSecret();
        if (rawSecret == null || rawSecret.isBlank()) {
            throw new IllegalStateException("monitor.auth.jwt.secret is not configured");
        }

        byte[] keyBytes;
        if (rawSecret.startsWith("base64:")) {
            keyBytes = Base64.getDecoder().decode(rawSecret.substring("base64:".length()).trim());
        } else {
            keyBytes = rawSecret.getBytes(StandardCharsets.UTF_8);
        }

        if (keyBytes.length < MIN_SECRET_BYTES) {
            throw new IllegalStateException(
                    "monitor.auth.jwt.secret must be at least " + MIN_SECRET_BYTES + " bytes for HS256");
        }

        return Keys.hmacShaKeyFor(keyBytes);
    }
}
