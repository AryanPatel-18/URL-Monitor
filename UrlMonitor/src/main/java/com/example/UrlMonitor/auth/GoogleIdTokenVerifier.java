package com.example.UrlMonitor.auth;

import io.jsonwebtoken.Claims;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.Jwts;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.RSAPublicKeySpec;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Cryptographic verifier for Google OIDC {@code id_token} JWTs using cached Google RSA JWKS keys
 * and {@code jjwt} 0.13.0. Enforces {@code alg=RS256}, issuer, audience/authorized party,
 * expiration (60s skew), non-blank {@code sub}/{@code email}, and strict boolean {@code email_verified == true}.
 */
@Component
@Profile("!test")
public class GoogleIdTokenVerifier {

    static final long MAX_CACHE_TTL_SECONDS = 21600L; // 6 hours
    static final long DEFAULT_CACHE_TTL_SECONDS = 3600L; // 1 hour
    static final long FORCED_REFRESH_COOLDOWN_SECONDS = 30L;
    static final long CLOCK_SKEW_SECONDS = 60L;
    private static final int MAX_ID_TOKEN_LENGTH = 8192;
    private static final int MIN_RSA_MODULUS_BITS = 2048;

    private final GoogleOAuthClient googleOAuthClient;
    private final AuthProperties authProperties;
    private final Clock clock;
    private final ObjectMapper objectMapper;

    private final Object refreshLock = new Object();
    private volatile CachedJwks cachedJwks = CachedJwks.EMPTY;
    private final AtomicReference<Instant> lastForcedRefreshAt = new AtomicReference<>();

    @Autowired
    public GoogleIdTokenVerifier(
            GoogleOAuthClient googleOAuthClient,
            AuthProperties authProperties,
            ObjectProvider<ObjectMapper> objectMapperProvider) {
        this(
                googleOAuthClient,
                authProperties,
                Clock.systemUTC(),
                objectMapperProvider.getIfAvailable(() -> JsonMapper.builder().build()));
    }

    public GoogleIdTokenVerifier(
            GoogleOAuthClient googleOAuthClient,
            AuthProperties authProperties,
            Clock clock,
            ObjectMapper objectMapper) {
        this.googleOAuthClient = Objects.requireNonNull(googleOAuthClient, "googleOAuthClient must not be null");
        this.authProperties = Objects.requireNonNull(authProperties, "authProperties must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
    }

    /**
     * Verified Google account identity extracted from a cryptographically validated ID token.
     * Omits {@code subject} and {@code email} from {@link #toString()} to prevent PII leakage.
     */
    public record GoogleIdentity(String subject, String email) {
        @Override
        public String toString() {
            return "GoogleIdentity[subject=***, email=***]";
        }
    }

    private record CachedJwks(Map<String, RSAPublicKey> keys, Instant expiresAt) {
        private static final CachedJwks EMPTY = new CachedJwks(Map.of(), Instant.EPOCH);

        private boolean isValid(Instant now) {
            return !keys.isEmpty() && now.isBefore(expiresAt);
        }
    }

    private record TokenHeader(String alg, String kid) {
    }

    public GoogleIdentity verifyIdToken(String idToken) {
        if (idToken == null || idToken.isBlank() || idToken.length() > MAX_ID_TOKEN_LENGTH) {
            throw invalidToken();
        }

        TokenHeader header = parseAndValidateHeader(idToken);
        RSAPublicKey publicKey = resolvePublicKey(header.kid());

        Claims claims;
        try {
            claims = Jwts.parser()
                    .verifyWith(publicKey)
                    .clock(() -> Date.from(clock.instant()))
                    .clockSkewSeconds(CLOCK_SKEW_SECONDS)
                    .build()
                    .parseSignedClaims(idToken)
                    .getPayload();
        } catch (JwtException | IllegalArgumentException ex) {
            throw invalidToken();
        }

        validateClaims(claims);

        String subject = claims.getSubject().trim();
        String email = claims.get("email", String.class).trim().toLowerCase(Locale.ROOT);
        return new GoogleIdentity(subject, email);
    }

    private TokenHeader parseAndValidateHeader(String idToken) {
        String[] parts = idToken.split("\\.", -1);
        if (parts.length != 3 || parts[0].isBlank() || parts[1].isBlank() || parts[2].isBlank()) {
            throw invalidToken();
        }

        JsonNode headerNode;
        try {
            byte[] decoded = Base64.getUrlDecoder().decode(parts[0]);
            headerNode = objectMapper.readTree(new String(decoded, StandardCharsets.UTF_8));
        } catch (IllegalArgumentException ex) {
            throw invalidToken();
        } catch (RuntimeException ex) {
            throw invalidToken();
        }

        String alg = headerNode.path("alg").isString() ? headerNode.path("alg").asString() : null;
        if (!"RS256".equals(alg)) {
            throw invalidToken();
        }

        String kid = headerNode.path("kid").isString() ? headerNode.path("kid").asString() : null;
        if (kid == null || kid.isBlank()) {
            throw invalidToken();
        }

        return new TokenHeader(alg, kid.trim());
    }

    private RSAPublicKey resolvePublicKey(String kid) {
        Instant now = clock.instant();
        CachedJwks current = cachedJwks;
        if (current.isValid(now)) {
            RSAPublicKey key = current.keys().get(kid);
            if (key != null) {
                return key;
            }
        }

        synchronized (refreshLock) {
            now = clock.instant();
            current = cachedJwks;
            boolean forcedRefresh = false;
            if (current.isValid(now)) {
                RSAPublicKey existingKey = current.keys().get(kid);
                if (existingKey != null) {
                    return existingKey;
                }
                Instant previousForced = lastForcedRefreshAt.get();
                if (previousForced != null
                        && Duration.between(previousForced, now)
                        .compareTo(Duration.ofSeconds(FORCED_REFRESH_COOLDOWN_SECONDS)) < 0) {
                    throw invalidToken();
                }
                forcedRefresh = true;
            }

            CachedJwks refreshed = refreshJwks(now);
            if (forcedRefresh) {
                lastForcedRefreshAt.set(now);
            }
            RSAPublicKey key = refreshed.keys().get(kid);
            if (key == null) {
                throw invalidToken();
            }
            return key;
        }
    }

    private CachedJwks refreshJwks(Instant now) {
        GoogleOAuthClient.JwksResponse response = googleOAuthClient.fetchJwks();
        Map<String, RSAPublicKey> parsedKeys = parseJwks(response.body());
        long maxAge = response.maxAgeSeconds();
        long ttlSeconds = maxAge < 0L ? DEFAULT_CACHE_TTL_SECONDS : Math.min(maxAge, MAX_CACHE_TTL_SECONDS);
        CachedJwks next = new CachedJwks(parsedKeys, now.plusSeconds(Math.max(0L, ttlSeconds)));
        cachedJwks = next;
        return next;
    }

    private Map<String, RSAPublicKey> parseJwks(String jwksJson) {
        if (jwksJson == null || jwksJson.isBlank()) {
            throw new AuthException(HttpStatus.BAD_GATEWAY, "Google JWKS response was empty");
        }

        JsonNode root;
        try {
            root = objectMapper.readTree(jwksJson);
        } catch (RuntimeException ex) {
            throw new AuthException(HttpStatus.BAD_GATEWAY, "Google JWKS response was malformed");
        }

        JsonNode keysNode = root.path("keys");
        if (!keysNode.isArray()) {
            throw new AuthException(HttpStatus.BAD_GATEWAY, "Google JWKS response was missing keys");
        }

        Map<String, RSAPublicKey> keys = new HashMap<>();
        KeyFactory keyFactory;
        try {
            keyFactory = KeyFactory.getInstance("RSA");
        } catch (GeneralSecurityException ex) {
            throw new AuthException(HttpStatus.BAD_GATEWAY, "RSA key verification is unavailable");
        }

        for (JsonNode jwk : keysNode) {
            String kty = textOrNull(jwk, "kty");
            if (!"RSA".equals(kty)) {
                continue;
            }
            String use = textOrNull(jwk, "use");
            if (use != null && !"sig".equals(use)) {
                continue;
            }
            String alg = textOrNull(jwk, "alg");
            if (alg != null && !"RS256".equals(alg)) {
                continue;
            }
            String kid = textOrNull(jwk, "kid");
            String n = textOrNull(jwk, "n");
            String e = textOrNull(jwk, "e");
            if (kid == null || n == null || e == null) {
                continue;
            }
            try {
                byte[] modulusBytes = Base64.getUrlDecoder().decode(n);
                byte[] exponentBytes = Base64.getUrlDecoder().decode(e);
                BigInteger modulus = new BigInteger(1, modulusBytes);
                BigInteger exponent = new BigInteger(1, exponentBytes);
                if (modulus.bitLength() < MIN_RSA_MODULUS_BITS) {
                    continue;
                }
                RSAPublicKey publicKey = (RSAPublicKey) keyFactory.generatePublic(
                        new RSAPublicKeySpec(modulus, exponent));
                keys.put(kid, publicKey);
            } catch (GeneralSecurityException | IllegalArgumentException ex) {
                // Skip individual malformed JWK entries so remaining valid keys still load.
            }
        }

        if (keys.isEmpty()) {
            throw new AuthException(HttpStatus.BAD_GATEWAY, "Google JWKS did not contain any valid RSA signing keys");
        }

        return Map.copyOf(keys);
    }

    private void validateClaims(Claims claims) {
        if (claims.getExpiration() == null) {
            throw invalidToken();
        }

        AuthProperties.Google google = authProperties.getGoogle();
        String clientId = google.getClientId();
        List<String> allowedIssuers = google.getAllowedIssuers();

        String issuer = claims.getIssuer();
        if (issuer == null || issuer.isBlank() || !allowedIssuers.contains(issuer)) {
            throw invalidToken();
        }

        Set<String> audiences = claims.getAudience();
        if (audiences == null || audiences.isEmpty() || !audiences.contains(clientId)) {
            throw invalidToken();
        }

        String azp = claims.get("azp", String.class);
        if (audiences.size() > 1) {
            if (azp == null || !clientId.equals(azp)) {
                throw invalidToken();
            }
        } else if (azp != null && !clientId.equals(azp)) {
            throw invalidToken();
        }

        String subject = claims.getSubject();
        if (subject == null || subject.isBlank()) {
            throw invalidToken();
        }

        String email = claims.get("email", String.class);
        if (email == null || email.isBlank()) {
            throw invalidToken();
        }

        Object rawEmailVerified = claims.get("email_verified");
        if (!(rawEmailVerified instanceof Boolean verified) || !verified) {
            throw new AuthException(HttpStatus.UNAUTHORIZED, "Google account email is not verified");
        }
    }

    private static String textOrNull(JsonNode node, String fieldName) {
        JsonNode field = node.path(fieldName);
        if (field.isString() && !field.asString().isBlank()) {
            return field.asString().trim();
        }
        return null;
    }

    private static AuthException invalidToken() {
        return new AuthException(HttpStatus.UNAUTHORIZED, "Invalid Google ID token");
    }
}
