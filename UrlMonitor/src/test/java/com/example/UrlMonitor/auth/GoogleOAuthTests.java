package com.example.UrlMonitor.auth;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.sun.net.httpserver.HttpServer;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.SimpleTransactionStatus;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import javax.crypto.SecretKey;
import java.io.IOException;
import java.io.OutputStream;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPublicKey;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class GoogleOAuthTests {

    private static final String TEST_CLIENT_ID = "1234567890-test.apps.googleusercontent.com";
    private static final String TEST_CLIENT_SECRET = "super-secret-google-client-secret-value";
    private static final String TEST_REDIRECT_URI = "http://localhost:5173/auth/google/callback";
    private static final String TEST_JWT_SECRET =
            "test-only-super-secret-signing-key-at-least-32-bytes";
    private static final String TEST_CODE = "4/0A-sensitive-google-auth-code-marker";
    private static final String TEST_VERIFIER =
            "abcdefghijklmnopqrstuvwxyz0123456789-ABCDEFGHIJKLMN"; // 51 chars (valid 43..128)
    private static final String TEST_EMAIL = "alice.google@example.com";
    private static final String TEST_SUB = "google-subject-1234567890";

    private static KeyPair primaryKeyPair;
    private static KeyPair secondaryKeyPair;
    private static KeyPair wrongKeyPair;

    private final ObjectMapper objectMapper = JsonMapper.builder().build();

    @BeforeAll
    static void generateRsaKeys() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        primaryKeyPair = generator.generateKeyPair();
        secondaryKeyPair = generator.generateKeyPair();
        wrongKeyPair = generator.generateKeyPair();
    }

    private static AuthProperties configuredAuthProperties() {
        AuthProperties props = new AuthProperties();
        props.getJwt().setSecret(TEST_JWT_SECRET);
        props.getJwt().setExpirationSeconds(1800L);
        props.getJwt().setIssuer("monitor-urls");
        AuthProperties.Google google = props.getGoogle();
        google.setEnabled(true);
        google.setClientId(TEST_CLIENT_ID);
        google.setClientSecret(TEST_CLIENT_SECRET);
        google.setAllowedRedirectUris(List.of(TEST_REDIRECT_URI));
        return props;
    }

    private static String toJwksJson(Map<String, RSAPublicKey> keys) {
        StringBuilder sb = new StringBuilder("{\"keys\":[");
        boolean first = true;
        for (Map.Entry<String, RSAPublicKey> entry : keys.entrySet()) {
            if (!first) {
                sb.append(',');
            }
            first = false;
            RSAPublicKey pub = entry.getValue();
            sb.append("{\"kty\":\"RSA\",\"use\":\"sig\",\"alg\":\"RS256\",\"kid\":\"")
                    .append(entry.getKey())
                    .append("\",\"n\":\"")
                    .append(base64UrlUnsigned(pub.getModulus()))
                    .append("\",\"e\":\"")
                    .append(base64UrlUnsigned(pub.getPublicExponent()))
                    .append("\"}");
        }
        sb.append("]}");
        return sb.toString();
    }

    private static String base64UrlUnsigned(BigInteger value) {
        byte[] raw = value.toByteArray();
        if (raw.length > 1 && raw[0] == 0) {
            byte[] stripped = new byte[raw.length - 1];
            System.arraycopy(raw, 1, stripped, 0, stripped.length);
            raw = stripped;
        }
        return Base64.getUrlEncoder().withoutPadding().encodeToString(raw);
    }

    private static String signRs256(
            KeyPair keyPair,
            String kid,
            String issuer,
            Object audience,
            String azp,
            String sub,
            String email,
            Object emailVerified,
            Instant issuedAt,
            Instant expiresAt) {
        var builder = Jwts.builder()
                .header().keyId(kid).and();
        if (issuer != null) {
            builder.issuer(issuer);
        }
        if (sub != null) {
            builder.subject(sub);
        }
        if (issuedAt != null) {
            builder.issuedAt(Date.from(issuedAt));
        }
        if (expiresAt != null) {
            builder.expiration(Date.from(expiresAt));
        }
        if (audience instanceof String singleAud) {
            builder.claim("aud", singleAud);
        } else if (audience instanceof List<?> multiAud) {
            builder.claim("aud", multiAud);
        }
        if (azp != null) {
            builder.claim("azp", azp);
        }
        if (email != null) {
            builder.claim("email", email);
        }
        if (emailVerified != null) {
            builder.claim("email_verified", emailVerified);
        }
        return builder.signWith(keyPair.getPrivate(), Jwts.SIG.RS256).compact();
    }

    @Nested
    class GoogleIdTokenVerifierTests {

        private MutableClock clock;
        private GoogleOAuthClient fakeClient;
        private GoogleIdTokenVerifier verifier;
        private AtomicInteger jwksFetchCount;
        private AtomicReference<GoogleOAuthClient.JwksResponse> jwksResponseRef;

        @BeforeEach
        void setUp() {
            clock = new MutableClock(Instant.parse("2026-12-21T10:00:00Z"));
            jwksFetchCount = new AtomicInteger(0);
            jwksResponseRef = new AtomicReference<>(new GoogleOAuthClient.JwksResponse(
                    toJwksJson(Map.of("kid-1", (RSAPublicKey) primaryKeyPair.getPublic())),
                    3600L));
            fakeClient = new GoogleOAuthClient() {
                @Override
                public String exchangeCodeForIdToken(String code, String redirectUri, String codeVerifier) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public JwksResponse fetchJwks() {
                    jwksFetchCount.incrementAndGet();
                    return jwksResponseRef.get();
                }
            };
            verifier = new GoogleIdTokenVerifier(fakeClient, configuredAuthProperties(), clock, objectMapper);
        }

        @Test
        void acceptsValidRs256TokenForBothGoogleIssuersAndCachesJwks() {
            Instant now = clock.instant();
            String token1 = signRs256(
                    primaryKeyPair, "kid-1", "https://accounts.google.com", TEST_CLIENT_ID, null,
                    TEST_SUB, "  Alice.Google@Example.com ", Boolean.TRUE, now, now.plusSeconds(3600));
            String token2 = signRs256(
                    primaryKeyPair, "kid-1", "accounts.google.com", TEST_CLIENT_ID, TEST_CLIENT_ID,
                    TEST_SUB, TEST_EMAIL, Boolean.TRUE, now, now.plusSeconds(3600));

            GoogleIdTokenVerifier.GoogleIdentity id1 = verifier.verifyIdToken(token1);
            GoogleIdTokenVerifier.GoogleIdentity id2 = verifier.verifyIdToken(token2);

            assertThat(id1.subject()).isEqualTo(TEST_SUB);
            assertThat(id1.email()).isEqualTo(TEST_EMAIL);
            assertThat(id1.toString()).doesNotContain(TEST_SUB).doesNotContain(TEST_EMAIL);
            assertThat(id2.subject()).isEqualTo(TEST_SUB);
            assertThat(jwksFetchCount.get()).isEqualTo(1);
        }

        @Test
        void rejectsWrongSignatureAlgNoneAndHs256Confusion() {
            Instant now = clock.instant();
            String wrongSig = signRs256(
                    wrongKeyPair, "kid-1", "https://accounts.google.com", TEST_CLIENT_ID, null,
                    TEST_SUB, TEST_EMAIL, Boolean.TRUE, now, now.plusSeconds(3600));

            assertThatThrownBy(() -> verifier.verifyIdToken(wrongSig))
                    .isInstanceOf(AuthException.class)
                    .extracting(ex -> ((AuthException) ex).getStatus())
                    .isEqualTo(HttpStatus.UNAUTHORIZED);

            // Unsigned alg=none token
            String noneHeader = Base64.getUrlEncoder().withoutPadding()
                    .encodeToString("{\"alg\":\"none\",\"kid\":\"kid-1\"}".getBytes(StandardCharsets.UTF_8));
            String payload = Base64.getUrlEncoder().withoutPadding()
                    .encodeToString(("{\"iss\":\"https://accounts.google.com\",\"aud\":\"" + TEST_CLIENT_ID
                            + "\",\"sub\":\"" + TEST_SUB + "\",\"email\":\"" + TEST_EMAIL
                            + "\",\"email_verified\":true,\"exp\":" + now.plusSeconds(3600).getEpochSecond() + "}")
                            .getBytes(StandardCharsets.UTF_8));
            String algNoneToken = noneHeader + "." + payload + ".";

            assertThatThrownBy(() -> verifier.verifyIdToken(algNoneToken))
                    .isInstanceOf(AuthException.class)
                    .extracting(ex -> ((AuthException) ex).getStatus())
                    .isEqualTo(HttpStatus.UNAUTHORIZED);

            // HS256 token pretending to carry kid-1
            SecretKey hmacKey = Keys.hmacShaKeyFor(TEST_JWT_SECRET.getBytes(StandardCharsets.UTF_8));
            String hs256Token = Jwts.builder()
                    .header().keyId("kid-1").and()
                    .issuer("https://accounts.google.com")
                    .claim("aud", TEST_CLIENT_ID)
                    .subject(TEST_SUB)
                    .claim("email", TEST_EMAIL)
                    .claim("email_verified", true)
                    .expiration(Date.from(now.plusSeconds(3600)))
                    .signWith(hmacKey, Jwts.SIG.HS256)
                    .compact();

            assertThatThrownBy(() -> verifier.verifyIdToken(hs256Token))
                    .isInstanceOf(AuthException.class)
                    .extracting(ex -> ((AuthException) ex).getStatus())
                    .isEqualTo(HttpStatus.UNAUTHORIZED);
        }

        @Test
        void enforcesExpWith60sSkewIssAudAzpSubEmailAndStrictBooleanEmailVerified() {
            Instant now = clock.instant();

            // Within 60s skew -> allowed
            String justExpired = signRs256(
                    primaryKeyPair, "kid-1", "https://accounts.google.com", TEST_CLIENT_ID, null,
                    TEST_SUB, TEST_EMAIL, Boolean.TRUE, now.minusSeconds(300), now.minusSeconds(30));
            assertThat(verifier.verifyIdToken(justExpired).email()).isEqualTo(TEST_EMAIL);

            // Expired beyond 60s skew
            String expired = signRs256(
                    primaryKeyPair, "kid-1", "https://accounts.google.com", TEST_CLIENT_ID, null,
                    TEST_SUB, TEST_EMAIL, Boolean.TRUE, now.minusSeconds(300), now.minusSeconds(61));
            assertUnauthorized(expired);

            // Missing exp
            assertUnauthorized(signRs256(
                    primaryKeyPair, "kid-1", "https://accounts.google.com", TEST_CLIENT_ID, null,
                    TEST_SUB, TEST_EMAIL, Boolean.TRUE, now, null));

            // Wrong issuer
            assertUnauthorized(signRs256(
                    primaryKeyPair, "kid-1", "https://evil.example.com", TEST_CLIENT_ID, null,
                    TEST_SUB, TEST_EMAIL, Boolean.TRUE, now, now.plusSeconds(3600)));

            // Wrong audience
            assertUnauthorized(signRs256(
                    primaryKeyPair, "kid-1", "https://accounts.google.com", "other-client-id", null,
                    TEST_SUB, TEST_EMAIL, Boolean.TRUE, now, now.plusSeconds(3600)));

            // Multi-aud valid when azp matches clientId
            String multiAudOk = signRs256(
                    primaryKeyPair, "kid-1", "https://accounts.google.com",
                    List.of(TEST_CLIENT_ID, "other-aud"), TEST_CLIENT_ID,
                    TEST_SUB, TEST_EMAIL, Boolean.TRUE, now, now.plusSeconds(3600));
            assertThat(verifier.verifyIdToken(multiAudOk).subject()).isEqualTo(TEST_SUB);

            // Multi-aud rejected when azp mismatches or missing
            assertUnauthorized(signRs256(
                    primaryKeyPair, "kid-1", "https://accounts.google.com",
                    List.of(TEST_CLIENT_ID, "other-aud"), "wrong-azp",
                    TEST_SUB, TEST_EMAIL, Boolean.TRUE, now, now.plusSeconds(3600)));
            assertUnauthorized(signRs256(
                    primaryKeyPair, "kid-1", "https://accounts.google.com",
                    List.of(TEST_CLIENT_ID, "other-aud"), null,
                    TEST_SUB, TEST_EMAIL, Boolean.TRUE, now, now.plusSeconds(3600)));

            // email_verified strict boolean true
            assertUnauthorized(signRs256(
                    primaryKeyPair, "kid-1", "https://accounts.google.com", TEST_CLIENT_ID, null,
                    TEST_SUB, TEST_EMAIL, Boolean.FALSE, now, now.plusSeconds(3600)));
            assertUnauthorized(signRs256(
                    primaryKeyPair, "kid-1", "https://accounts.google.com", TEST_CLIENT_ID, null,
                    TEST_SUB, TEST_EMAIL, null, now, now.plusSeconds(3600)));
            assertUnauthorized(signRs256(
                    primaryKeyPair, "kid-1", "https://accounts.google.com", TEST_CLIENT_ID, null,
                    TEST_SUB, TEST_EMAIL, "true", now, now.plusSeconds(3600)));

            // Blank sub / email
            assertUnauthorized(signRs256(
                    primaryKeyPair, "kid-1", "https://accounts.google.com", TEST_CLIENT_ID, null,
                    "   ", TEST_EMAIL, Boolean.TRUE, now, now.plusSeconds(3600)));
            assertUnauthorized(signRs256(
                    primaryKeyPair, "kid-1", "https://accounts.google.com", TEST_CLIENT_ID, null,
                    TEST_SUB, "   ", Boolean.TRUE, now, now.plusSeconds(3600)));
        }

        @Test
        void throttlesForcedJwksRefreshOnUnknownKidAndAcceptsRotatedKeyAfterCooldown() {
            Instant now = clock.instant();
            // Warm cache with kid-1
            String tokenKid1 = signRs256(
                    primaryKeyPair, "kid-1", "https://accounts.google.com", TEST_CLIENT_ID, null,
                    TEST_SUB, TEST_EMAIL, Boolean.TRUE, now, now.plusSeconds(3600));
            assertThat(verifier.verifyIdToken(tokenKid1).subject()).isEqualTo(TEST_SUB);
            assertThat(jwksFetchCount.get()).isEqualTo(1);

            // Unknown kid triggers at most ONE forced refresh
            String forgedKid1 = signRs256(
                    secondaryKeyPair, "kid-forged-1", "https://accounts.google.com", TEST_CLIENT_ID, null,
                    TEST_SUB, TEST_EMAIL, Boolean.TRUE, now, now.plusSeconds(3600));
            assertUnauthorized(forgedKid1);
            assertThat(jwksFetchCount.get()).isEqualTo(2);

            // Subsequent unknown kid within 30s cooldown does NOT trigger another fetch
            clock.advanceSeconds(10);
            String forgedKid2 = signRs256(
                    secondaryKeyPair, "kid-forged-2", "https://accounts.google.com", TEST_CLIENT_ID, null,
                    TEST_SUB, TEST_EMAIL, Boolean.TRUE, clock.instant(), clock.instant().plusSeconds(3600));
            assertUnauthorized(forgedKid2);
            assertThat(jwksFetchCount.get()).isEqualTo(2);

            // After cooldown elapses, rotated kid-2 is picked up
            jwksResponseRef.set(new GoogleOAuthClient.JwksResponse(
                    toJwksJson(Map.of("kid-2", (RSAPublicKey) secondaryKeyPair.getPublic())),
                    3600L));
            clock.advanceSeconds(25);
            String rotatedToken = signRs256(
                    secondaryKeyPair, "kid-2", "https://accounts.google.com", TEST_CLIENT_ID, null,
                    TEST_SUB, TEST_EMAIL, Boolean.TRUE, clock.instant(), clock.instant().plusSeconds(3600));
            assertThat(verifier.verifyIdToken(rotatedToken).subject()).isEqualTo(TEST_SUB);
            assertThat(jwksFetchCount.get()).isEqualTo(3);
        }

        @Test
        void respectsZeroMaxAgeWithoutPinningCacheAndSkipsMalformedJwkEntries() {
            Instant now = clock.instant();
            RSAPublicKey primaryPub = (RSAPublicKey) primaryKeyPair.getPublic();
            String mixedJwks = "{\"keys\":["
                    + "{\"kty\":\"RSA\",\"use\":\"sig\",\"alg\":\"RS256\",\"kid\":\"bad-kid\",\"n\":\"!!!not-base64!!!\",\"e\":\"AQAB\"},"
                    + "{\"kty\":\"RSA\",\"use\":\"sig\",\"alg\":\"RS256\",\"kid\":\"kid-1\",\"n\":\""
                    + base64UrlUnsigned(primaryPub.getModulus())
                    + "\",\"e\":\""
                    + base64UrlUnsigned(primaryPub.getPublicExponent())
                    + "\"}"
                    + "]}";
            jwksResponseRef.set(new GoogleOAuthClient.JwksResponse(mixedJwks, 0L));

            String token = signRs256(
                    primaryKeyPair, "kid-1", "https://accounts.google.com", TEST_CLIENT_ID, null,
                    TEST_SUB, TEST_EMAIL, Boolean.TRUE, now, now.plusSeconds(3600));

            // Malformed JWK entry is skipped while valid kid-1 succeeds
            assertThat(verifier.verifyIdToken(token).subject()).isEqualTo(TEST_SUB);
            assertThat(jwksFetchCount.get()).isEqualTo(1);

            // maxAge=0 must NOT be promoted to 3600s default TTL; next verification re-fetches immediately
            assertThat(verifier.verifyIdToken(token).subject()).isEqualTo(TEST_SUB);
            assertThat(jwksFetchCount.get()).isEqualTo(2);

            // All malformed keys still fail with 502 Bad Gateway
            jwksResponseRef.set(new GoogleOAuthClient.JwksResponse(
                    "{\"keys\":[{\"kty\":\"RSA\",\"use\":\"sig\",\"alg\":\"RS256\",\"kid\":\"bad-only\",\"n\":\"!!!\",\"e\":\"AQAB\"}]}",
                    3600L));
            assertThatThrownBy(() -> verifier.verifyIdToken(token))
                    .isInstanceOf(AuthException.class)
                    .extracting(ex -> ((AuthException) ex).getStatus())
                    .isEqualTo(HttpStatus.BAD_GATEWAY);
        }

        @Test
        void doesNotConsumeForcedRefreshCooldownWhenUpstreamFetchFails() {
            Instant now = clock.instant();
            String tokenKid1 = signRs256(
                    primaryKeyPair, "kid-1", "https://accounts.google.com", TEST_CLIENT_ID, null,
                    TEST_SUB, TEST_EMAIL, Boolean.TRUE, now, now.plusSeconds(3600));
            assertThat(verifier.verifyIdToken(tokenKid1).subject()).isEqualTo(TEST_SUB);

            AtomicInteger attempts = new AtomicInteger(0);
            GoogleOAuthClient flakyClient = new GoogleOAuthClient() {
                @Override
                public String exchangeCodeForIdToken(String code, String redirectUri, String codeVerifier) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public JwksResponse fetchJwks() {
                    int attempt = attempts.incrementAndGet();
                    if (attempt == 1) {
                        return new JwksResponse(
                                toJwksJson(Map.of("kid-1", (RSAPublicKey) primaryKeyPair.getPublic())),
                                3600L);
                    }
                    if (attempt == 2) {
                        throw new AuthException(HttpStatus.BAD_GATEWAY, "transient failure");
                    }
                    return new JwksResponse(
                            toJwksJson(Map.of("kid-2", (RSAPublicKey) secondaryKeyPair.getPublic())),
                            3600L);
                }
            };
            GoogleIdTokenVerifier flakyVerifier =
                    new GoogleIdTokenVerifier(flakyClient, configuredAuthProperties(), clock, objectMapper);
            assertThat(flakyVerifier.verifyIdToken(tokenKid1).subject()).isEqualTo(TEST_SUB);

            // First unknown kid triggers forced refresh which fails with 502
            String rotatedToken = signRs256(
                    secondaryKeyPair, "kid-2", "https://accounts.google.com", TEST_CLIENT_ID, null,
                    TEST_SUB, TEST_EMAIL, Boolean.TRUE, now, now.plusSeconds(3600));
            assertThatThrownBy(() -> flakyVerifier.verifyIdToken(rotatedToken))
                    .isInstanceOf(AuthException.class)
                    .extracting(ex -> ((AuthException) ex).getStatus())
                    .isEqualTo(HttpStatus.BAD_GATEWAY);

            // Immediately retrying within 30s must succeed because failed refresh did not consume cooldown
            assertThat(flakyVerifier.verifyIdToken(rotatedToken).subject()).isEqualTo(TEST_SUB);
            assertThat(attempts.get()).isEqualTo(3);
        }

        private void assertUnauthorized(String token) {
            assertThatThrownBy(() -> verifier.verifyIdToken(token))
                    .isInstanceOf(AuthException.class)
                    .extracting(ex -> ((AuthException) ex).getStatus())
                    .isEqualTo(HttpStatus.UNAUTHORIZED);
        }
    }

    @Nested
    class JdkGoogleOAuthClientTests {

        private HttpServer server;
        private ListAppender<ILoggingEvent> logAppender;
        private Logger clientLogger;

        @BeforeEach
        void attachLogger() {
            clientLogger = (Logger) LoggerFactory.getLogger(GoogleOAuthClient.JdkGoogleOAuthClient.class);
            logAppender = new ListAppender<>();
            logAppender.start();
            clientLogger.addAppender(logAppender);
        }

        @AfterEach
        void cleanup() {
            if (server != null) {
                server.stop(0);
            }
            if (clientLogger != null && logAppender != null) {
                clientLogger.detachAppender(logAppender);
                logAppender.stop();
            }
        }

        @Test
        void exchangesCodeParsesJwksCacheControlAndMapsErrorsWithoutLeakingSecrets() throws IOException {
            AtomicReference<String> receivedBody = new AtomicReference<>();
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            int port = server.getAddress().getPort();

            server.createContext("/token-ok", exchange -> {
                receivedBody.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
                writeJson(exchange, 200, "{\"id_token\":\"fake.id.token\",\"access_token\":\"fake-access\"}");
            });
            server.createContext("/token-invalid", exchange ->
                    writeJson(exchange, 400, "{\"error\":\"invalid_grant\",\"error_description\":\""
                            + TEST_CODE + " " + TEST_EMAIL + "\"}"));
            server.createContext("/token-500", exchange ->
                    writeJson(exchange, 500, "{\"error\":\"server_error\"}"));
            server.createContext("/jwks", exchange -> {
                exchange.getResponseHeaders().add("Cache-Control", "public, max-age=1800, must-revalidate");
                writeJson(exchange, 200, "{\"keys\":[]}");
            });
            server.start();

            AuthProperties props = configuredAuthProperties();
            props.getGoogle().setTokenUri("http://127.0.0.1:" + port + "/token-ok");
            props.getGoogle().setJwksUri("http://127.0.0.1:" + port + "/jwks");
            HttpClient httpClient = HttpClient.newBuilder()
                    .connectTimeout(Duration.ofSeconds(2))
                    .followRedirects(HttpClient.Redirect.NEVER)
                    .build();

            GoogleOAuthClient.JdkGoogleOAuthClient client =
                    new GoogleOAuthClient.JdkGoogleOAuthClient(props, httpClient, objectMapper);

            String idToken = client.exchangeCodeForIdToken(TEST_CODE, TEST_REDIRECT_URI, TEST_VERIFIER);
            assertThat(idToken).isEqualTo("fake.id.token");
            assertThat(receivedBody.get())
                    .contains("grant_type=authorization_code")
                    .contains("client_id=" + TEST_CLIENT_ID)
                    .contains("code_verifier=" + TEST_VERIFIER);

            GoogleOAuthClient.JwksResponse jwks = client.fetchJwks();
            assertThat(jwks.maxAgeSeconds()).isEqualTo(1800L);
            assertThat(jwks.body()).isEqualTo("{\"keys\":[]}");

            props.getGoogle().setTokenUri("http://127.0.0.1:" + port + "/token-invalid");
            assertThatThrownBy(() -> client.exchangeCodeForIdToken(TEST_CODE, TEST_REDIRECT_URI, TEST_VERIFIER))
                    .isInstanceOf(AuthException.class)
                    .extracting(ex -> ((AuthException) ex).getStatus())
                    .isEqualTo(HttpStatus.UNAUTHORIZED);

            props.getGoogle().setTokenUri("http://127.0.0.1:" + port + "/token-500");
            assertThatThrownBy(() -> client.exchangeCodeForIdToken(TEST_CODE, TEST_REDIRECT_URI, TEST_VERIFIER))
                    .isInstanceOf(AuthException.class)
                    .extracting(ex -> ((AuthException) ex).getStatus())
                    .isEqualTo(HttpStatus.BAD_GATEWAY);

            assertLogsContainNone(logAppender,
                    TEST_CODE, TEST_VERIFIER, TEST_CLIENT_SECRET, "fake.id.token", "fake-access", TEST_EMAIL);
        }

        @Test
        void rejectsOversizedTokenAndJwksResponsesWithBadGateway() throws IOException {
            String oversizedTokenBody = "{\"id_token\":\""
                    + "a".repeat(GoogleOAuthClient.JdkGoogleOAuthClient.MAX_TOKEN_RESPONSE_BYTES + 16)
                    + "\"}";
            String oversizedJwksBody = "{\"keys\":[\""
                    + "b".repeat(GoogleOAuthClient.JdkGoogleOAuthClient.MAX_JWKS_RESPONSE_BYTES + 16)
                    + "\"]}";

            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            int port = server.getAddress().getPort();
            server.createContext("/token-big", exchange -> writeJson(exchange, 200, oversizedTokenBody));
            server.createContext("/jwks-big", exchange -> writeJson(exchange, 200, oversizedJwksBody));
            server.start();

            AuthProperties props = configuredAuthProperties();
            props.getGoogle().setTokenUri("http://127.0.0.1:" + port + "/token-big");
            props.getGoogle().setJwksUri("http://127.0.0.1:" + port + "/jwks-big");
            HttpClient httpClient = HttpClient.newBuilder()
                    .connectTimeout(Duration.ofSeconds(2))
                    .followRedirects(HttpClient.Redirect.NEVER)
                    .build();

            GoogleOAuthClient.JdkGoogleOAuthClient client =
                    new GoogleOAuthClient.JdkGoogleOAuthClient(props, httpClient, objectMapper);

            assertThatThrownBy(() -> client.exchangeCodeForIdToken(TEST_CODE, TEST_REDIRECT_URI, TEST_VERIFIER))
                    .isInstanceOf(AuthException.class)
                    .extracting(ex -> ((AuthException) ex).getStatus())
                    .isEqualTo(HttpStatus.BAD_GATEWAY);

            assertThatThrownBy(client::fetchJwks)
                    .isInstanceOf(AuthException.class)
                    .extracting(ex -> ((AuthException) ex).getStatus())
                    .isEqualTo(HttpStatus.BAD_GATEWAY);
        }

        @Test
        void parsesCacheControlDirectivesForAbsentZeroNoStoreAndNoCache() {
            assertThat(GoogleOAuthClient.JdkGoogleOAuthClient.parseMaxAgeSeconds(null)).isEqualTo(-1L);
            assertThat(GoogleOAuthClient.JdkGoogleOAuthClient.parseMaxAgeSeconds("   ")).isEqualTo(-1L);
            assertThat(GoogleOAuthClient.JdkGoogleOAuthClient.parseMaxAgeSeconds("public, must-revalidate")).isEqualTo(-1L);
            assertThat(GoogleOAuthClient.JdkGoogleOAuthClient.parseMaxAgeSeconds("max-age=999999999999999999999999")).isEqualTo(-1L);
            assertThat(GoogleOAuthClient.JdkGoogleOAuthClient.parseMaxAgeSeconds("public, max-age=0")).isEqualTo(0L);
            assertThat(GoogleOAuthClient.JdkGoogleOAuthClient.parseMaxAgeSeconds("no-store")).isEqualTo(0L);
            assertThat(GoogleOAuthClient.JdkGoogleOAuthClient.parseMaxAgeSeconds("public, max-age=3600, no-store")).isEqualTo(0L);
            assertThat(GoogleOAuthClient.JdkGoogleOAuthClient.parseMaxAgeSeconds("no-cache, max-age=3600")).isEqualTo(0L);
            assertThat(GoogleOAuthClient.JdkGoogleOAuthClient.parseMaxAgeSeconds("public, max-age=1800")).isEqualTo(1800L);
        }

        private void writeJson(com.sun.net.httpserver.HttpExchange exchange, int status, String body)
                throws IOException {
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(bytes);
            }
        }
    }

    @Nested
    class GoogleOAuthServiceTests {

        private AuthProperties authProperties;
        private GoogleOAuthClient googleOAuthClient;
        private GoogleIdTokenVerifier googleIdTokenVerifier;
        private UserRepository userRepository;
        private EmailVerificationTokenStore tokenStore;
        private JwtTokenProvider jwtTokenProvider;
        private PlatformTransactionManager transactionManager;
        private GoogleOAuthService service;
        private ListAppender<ILoggingEvent> logAppender;
        private Logger serviceLogger;

        @BeforeEach
        void setUp() {
            authProperties = configuredAuthProperties();
            googleOAuthClient = mock(GoogleOAuthClient.class);
            googleIdTokenVerifier = mock(GoogleIdTokenVerifier.class);
            userRepository = mock(UserRepository.class);
            tokenStore = mock(EmailVerificationTokenStore.class);
            jwtTokenProvider = new JwtTokenProvider(authProperties);
            transactionManager = mock(PlatformTransactionManager.class);
            when(transactionManager.getTransaction(any())).thenAnswer(inv -> new SimpleTransactionStatus());

            service = new GoogleOAuthService(
                    authProperties,
                    googleOAuthClient,
                    googleIdTokenVerifier,
                    userRepository,
                    tokenStore,
                    jwtTokenProvider,
                    transactionManager);

            serviceLogger = (Logger) LoggerFactory.getLogger(GoogleOAuthService.class);
            logAppender = new ListAppender<>();
            logAppender.start();
            serviceLogger.addAppender(logAppender);
        }

        @AfterEach
        void tearDown() {
            if (serviceLogger != null && logAppender != null) {
                serviceLogger.detachAppender(logAppender);
                logAppender.stop();
            }
        }

        @Test
        void createsNewGoogleUserOutsideDbTransactionAndNeverLogsSecretsOrEmail() {
            String fakeIdToken = "eyJhbGciOiJSUzI1NiJ9.payload.signature";
            UUID createdId = UUID.randomUUID();
            when(googleOAuthClient.exchangeCodeForIdToken(TEST_CODE, TEST_REDIRECT_URI, TEST_VERIFIER))
                    .thenReturn(fakeIdToken);
            when(googleIdTokenVerifier.verifyIdToken(fakeIdToken))
                    .thenReturn(new GoogleIdTokenVerifier.GoogleIdentity(TEST_SUB, TEST_EMAIL));
            when(userRepository.findByGoogleSub(TEST_SUB)).thenReturn(Optional.empty());
            when(userRepository.findByEmailIgnoreCase(TEST_EMAIL)).thenReturn(Optional.empty());
            when(userRepository.saveAndFlush(any(User.class))).thenAnswer(inv -> {
                User u = inv.getArgument(0);
                u.setId(createdId);
                return u;
            });

            GoogleOAuthDtos.GoogleLoginRequest request =
                    new GoogleOAuthDtos.GoogleLoginRequest(TEST_CODE, TEST_REDIRECT_URI, TEST_VERIFIER);
            assertThat(request.toString()).doesNotContain(TEST_CODE).doesNotContain(TEST_VERIFIER);
            assertThat(authProperties.getGoogle().toString()).doesNotContain(TEST_CLIENT_SECRET);

            LoginResponse response = service.authenticateWithGoogle(request);

            assertThat(response.userId()).isEqualTo(createdId);
            assertThat(response.email()).isEqualTo(TEST_EMAIL);
            assertThat(response.tokenType()).isEqualTo("Bearer");
            assertThat(response.expiresInSeconds()).isEqualTo(1800L);
            assertThat(jwtTokenProvider.parseAndValidate(response.accessToken()).userId()).isEqualTo(createdId);

            // Outbound HTTPS exchange & JWKS verification MUST happen before DB transaction opens
            InOrder order = inOrder(googleOAuthClient, googleIdTokenVerifier, transactionManager);
            order.verify(googleOAuthClient).exchangeCodeForIdToken(TEST_CODE, TEST_REDIRECT_URI, TEST_VERIFIER);
            order.verify(googleIdTokenVerifier).verifyIdToken(fakeIdToken);
            order.verify(transactionManager).getTransaction(any());
            order.verify(transactionManager).commit(any(TransactionStatus.class));

            verify(tokenStore, never()).revokeTokensForUser(any());
            assertLogsContainNone(logAppender,
                    TEST_CODE, TEST_VERIFIER, TEST_CLIENT_SECRET, fakeIdToken, TEST_EMAIL, TEST_SUB);
        }

        @Test
        void signsInReturningGoogleSubUserWithoutModifyingAccount() {
            UUID existingId = UUID.randomUUID();
            User existing = User.createGoogleUser(TEST_EMAIL, TEST_SUB);
            existing.setId(existingId);

            when(googleOAuthClient.exchangeCodeForIdToken(anyString(), anyString(), anyString()))
                    .thenReturn("id-token");
            when(googleIdTokenVerifier.verifyIdToken("id-token"))
                    .thenReturn(new GoogleIdTokenVerifier.GoogleIdentity(TEST_SUB, TEST_EMAIL));
            when(userRepository.findByGoogleSub(TEST_SUB)).thenReturn(Optional.of(existing));

            LoginResponse response = service.authenticateWithGoogle(
                    new GoogleOAuthDtos.GoogleLoginRequest(TEST_CODE, TEST_REDIRECT_URI, TEST_VERIFIER));

            assertThat(response.userId()).isEqualTo(existingId);
            verify(userRepository, never()).saveAndFlush(any());
            verify(tokenStore, never()).revokeTokensForUser(any());
        }

        @Test
        void linksVerifiedLocalAccountToBothAndKeepsPasswordHash() {
            UUID existingId = UUID.randomUUID();
            User localUser = new User(TEST_EMAIL, "$2a$10$existinghash", true);
            localUser.setId(existingId);

            when(googleOAuthClient.exchangeCodeForIdToken(anyString(), anyString(), anyString()))
                    .thenReturn("id-token");
            when(googleIdTokenVerifier.verifyIdToken("id-token"))
                    .thenReturn(new GoogleIdTokenVerifier.GoogleIdentity(TEST_SUB, TEST_EMAIL));
            when(userRepository.findByGoogleSub(TEST_SUB)).thenReturn(Optional.empty());
            when(userRepository.findByEmailIgnoreCase(TEST_EMAIL)).thenReturn(Optional.of(localUser));
            when(userRepository.saveAndFlush(localUser)).thenReturn(localUser);

            LoginResponse response = service.authenticateWithGoogle(
                    new GoogleOAuthDtos.GoogleLoginRequest(TEST_CODE, TEST_REDIRECT_URI, TEST_VERIFIER));

            assertThat(response.userId()).isEqualTo(existingId);
            assertThat(localUser.getAuthProvider()).isEqualTo(User.PROVIDER_BOTH);
            assertThat(localUser.getPasswordHash()).isEqualTo("$2a$10$existinghash");
            assertThat(localUser.getGoogleSub()).isEqualTo(TEST_SUB);
            verify(tokenStore, never()).revokeTokensForUser(any());
        }

        @Test
        void linksUnverifiedLocalAccountToGoogleClearsPasswordAndRevokesRedisTokensAfterCommit() {
            UUID existingId = UUID.randomUUID();
            User unverifiedLocal = new User(TEST_EMAIL, "$2a$10$attackerhash", false);
            unverifiedLocal.setId(existingId);

            when(googleOAuthClient.exchangeCodeForIdToken(anyString(), anyString(), anyString()))
                    .thenReturn("id-token");
            when(googleIdTokenVerifier.verifyIdToken("id-token"))
                    .thenReturn(new GoogleIdTokenVerifier.GoogleIdentity(TEST_SUB, TEST_EMAIL));
            when(userRepository.findByGoogleSub(TEST_SUB)).thenReturn(Optional.empty());
            when(userRepository.findByEmailIgnoreCase(TEST_EMAIL)).thenReturn(Optional.of(unverifiedLocal));
            when(userRepository.saveAndFlush(unverifiedLocal)).thenReturn(unverifiedLocal);

            LoginResponse response = service.authenticateWithGoogle(
                    new GoogleOAuthDtos.GoogleLoginRequest(TEST_CODE, TEST_REDIRECT_URI, TEST_VERIFIER));

            assertThat(response.userId()).isEqualTo(existingId);
            assertThat(unverifiedLocal.getAuthProvider()).isEqualTo(User.PROVIDER_GOOGLE);
            assertThat(unverifiedLocal.getPasswordHash()).isNull();
            assertThat(unverifiedLocal.isEmailVerified()).isTrue();
            assertThat(unverifiedLocal.getGoogleSub()).isEqualTo(TEST_SUB);

            InOrder order = inOrder(transactionManager, tokenStore);
            order.verify(transactionManager).commit(any(TransactionStatus.class));
            order.verify(tokenStore).revokeTokensForUser(existingId);

            // Even if Redis revocation fails transiently, login still succeeds safely (passwordHash is null)
            doThrow(new RuntimeException("redis down")).when(tokenStore).revokeTokensForUser(existingId);
            unverifiedLocal.setEmailVerified(false);
            unverifiedLocal.setPasswordHash("$2a$10$attackerhash2");
            unverifiedLocal.setGoogleSub(null);
            unverifiedLocal.setAuthProvider(User.PROVIDER_LOCAL);
            LoginResponse retryResponse = service.authenticateWithGoogle(
                    new GoogleOAuthDtos.GoogleLoginRequest(TEST_CODE, TEST_REDIRECT_URI, TEST_VERIFIER));
            assertThat(retryResponse.userId()).isEqualTo(existingId);
            assertThat(unverifiedLocal.getPasswordHash()).isNull();
        }

        @Test
        void rejectsEmailLinkedToDifferentGoogleSubAndHandlesIntegrityRace() {
            User boundToOther = User.createGoogleUser(TEST_EMAIL, "different-sub");
            boundToOther.setId(UUID.randomUUID());

            when(googleOAuthClient.exchangeCodeForIdToken(anyString(), anyString(), anyString()))
                    .thenReturn("id-token");
            when(googleIdTokenVerifier.verifyIdToken("id-token"))
                    .thenReturn(new GoogleIdTokenVerifier.GoogleIdentity(TEST_SUB, TEST_EMAIL));
            when(userRepository.findByGoogleSub(TEST_SUB)).thenReturn(Optional.empty());
            when(userRepository.findByEmailIgnoreCase(TEST_EMAIL)).thenReturn(Optional.of(boundToOther));

            assertThatThrownBy(() -> service.authenticateWithGoogle(
                    new GoogleOAuthDtos.GoogleLoginRequest(TEST_CODE, TEST_REDIRECT_URI, TEST_VERIFIER)))
                    .isInstanceOf(AuthException.class)
                    .extracting(ex -> ((AuthException) ex).getStatus())
                    .isEqualTo(HttpStatus.CONFLICT);

            // Race: first insert throws DataIntegrityViolationException, retry finds committed user
            User committedByRace = User.createGoogleUser(TEST_EMAIL, TEST_SUB);
            committedByRace.setId(UUID.randomUUID());
            when(userRepository.findByGoogleSub(TEST_SUB))
                    .thenReturn(Optional.empty())
                    .thenReturn(Optional.of(committedByRace));
            when(userRepository.findByEmailIgnoreCase(TEST_EMAIL)).thenReturn(Optional.empty());
            when(userRepository.saveAndFlush(any(User.class)))
                    .thenThrow(new DataIntegrityViolationException("duplicate google_sub"));

            LoginResponse response = service.authenticateWithGoogle(
                    new GoogleOAuthDtos.GoogleLoginRequest(TEST_CODE, TEST_REDIRECT_URI, TEST_VERIFIER));
            assertThat(response.userId()).isEqualTo(committedByRace.getId());
        }

        @Test
        void rejectsDisabledOAuthDisallowedRedirectUriAndUpstreamErrors() {
            // Disabled -> 503
            authProperties.getGoogle().setEnabled(false);
            assertThat(service.getProviders().google().enabled()).isFalse();
            assertThat(service.getProviders().google().clientId()).isNull();
            assertThatThrownBy(() -> service.authenticateWithGoogle(
                    new GoogleOAuthDtos.GoogleLoginRequest(TEST_CODE, TEST_REDIRECT_URI, TEST_VERIFIER)))
                    .isInstanceOf(AuthException.class)
                    .extracting(ex -> ((AuthException) ex).getStatus())
                    .isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
            verifyNoInteractions(googleOAuthClient);

            // Disallowed redirect URI -> 400 without calling Google
            authProperties.getGoogle().setEnabled(true);
            assertThatThrownBy(() -> service.authenticateWithGoogle(
                    new GoogleOAuthDtos.GoogleLoginRequest(
                            TEST_CODE, "https://evil.example.com/callback", TEST_VERIFIER)))
                    .isInstanceOf(AuthException.class)
                    .extracting(ex -> ((AuthException) ex).getStatus())
                    .isEqualTo(HttpStatus.BAD_REQUEST);
            verifyNoInteractions(googleOAuthClient);

            // Upstream 401
            doThrow(new AuthException(HttpStatus.UNAUTHORIZED, "Google authorization code exchange failed"))
                    .when(googleOAuthClient).exchangeCodeForIdToken(TEST_CODE, TEST_REDIRECT_URI, TEST_VERIFIER);
            assertThatThrownBy(() -> service.authenticateWithGoogle(
                    new GoogleOAuthDtos.GoogleLoginRequest(TEST_CODE, TEST_REDIRECT_URI, TEST_VERIFIER)))
                    .isInstanceOf(AuthException.class)
                    .extracting(ex -> ((AuthException) ex).getStatus())
                    .isEqualTo(HttpStatus.UNAUTHORIZED);

            // Upstream 502
            doThrow(new AuthException(HttpStatus.BAD_GATEWAY, "Google authentication service unavailable"))
                    .when(googleOAuthClient).exchangeCodeForIdToken(TEST_CODE, TEST_REDIRECT_URI, TEST_VERIFIER);
            assertThatThrownBy(() -> service.authenticateWithGoogle(
                    new GoogleOAuthDtos.GoogleLoginRequest(TEST_CODE, TEST_REDIRECT_URI, TEST_VERIFIER)))
                    .isInstanceOf(AuthException.class)
                    .extracting(ex -> ((AuthException) ex).getStatus())
                    .isEqualTo(HttpStatus.BAD_GATEWAY);
        }
    }

    @Nested
    @WebMvcTest(controllers = GoogleOAuthController.class)
    @Import({
            SecurityConfig.class,
            JwtTokenProvider.class,
            JwtAuthenticationFilter.class,
            AuthExceptionHandler.class
    })
    @TestPropertySource(properties = {
            "monitor.auth.jwt.secret=test-only-super-secret-signing-key-at-least-32-bytes",
            "monitor.auth.jwt.expiration-seconds=1800",
            "monitor.auth.jwt.issuer=monitor-urls"
    })
    class GoogleOAuthControllerWebMvcTests {

        @Autowired
        private MockMvc mockMvc;

        @Autowired
        private ObjectMapper webObjectMapper;

        @MockitoBean
        private GoogleOAuthService googleOAuthService;

        @Test
        void providersEndpointIsPublicAndNeverIncludesClientSecret() throws Exception {
            when(googleOAuthService.getProviders()).thenReturn(
                    new GoogleOAuthDtos.AuthProvidersResponse(
                            true,
                            new GoogleOAuthDtos.GoogleProviderInfo(true, TEST_CLIENT_ID)));

            mockMvc.perform(get("/api/v1/auth/providers"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.emailPasswordEnabled").value(true))
                    .andExpect(jsonPath("$.google.enabled").value(true))
                    .andExpect(jsonPath("$.google.clientId").value(TEST_CLIENT_ID))
                    .andExpect(content().string(org.hamcrest.Matchers.not(
                            org.hamcrest.Matchers.containsString("clientSecret"))));
        }

        @Test
        void googleEndpointValidatesRequestReturnsLoginResponseAndMapsAuthExceptions() throws Exception {
            UUID userId = UUID.randomUUID();
            when(googleOAuthService.authenticateWithGoogle(any(GoogleOAuthDtos.GoogleLoginRequest.class)))
                    .thenReturn(new LoginResponse("jwt-token", "Bearer", 1800L, userId, TEST_EMAIL));

            // Invalid PKCE verifier (< 43 chars) -> 400
            mockMvc.perform(post("/api/v1/auth/google")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(webObjectMapper.writeValueAsString(
                                    new GoogleOAuthDtos.GoogleLoginRequest(TEST_CODE, TEST_REDIRECT_URI, "too-short"))))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status").value(400))
                    .andExpect(jsonPath("$.fieldErrors").isArray());

            // Valid request -> 200 with exact 5-field LoginResponse
            mockMvc.perform(post("/api/v1/auth/google")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(webObjectMapper.writeValueAsString(
                                    new GoogleOAuthDtos.GoogleLoginRequest(TEST_CODE, TEST_REDIRECT_URI, TEST_VERIFIER))))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.accessToken").value("jwt-token"))
                    .andExpect(jsonPath("$.tokenType").value("Bearer"))
                    .andExpect(jsonPath("$.expiresInSeconds").value(1800))
                    .andExpect(jsonPath("$.userId").value(userId.toString()))
                    .andExpect(jsonPath("$.email").value(TEST_EMAIL))
                    .andExpect(jsonPath("$.length()").value(5));

            // Disabled -> 503 via AuthExceptionHandler
            when(googleOAuthService.authenticateWithGoogle(any(GoogleOAuthDtos.GoogleLoginRequest.class)))
                    .thenThrow(new AuthException(HttpStatus.SERVICE_UNAVAILABLE, "Google sign-in is not enabled"));
            mockMvc.perform(post("/api/v1/auth/google")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(webObjectMapper.writeValueAsString(
                                    new GoogleOAuthDtos.GoogleLoginRequest(TEST_CODE, TEST_REDIRECT_URI, TEST_VERIFIER))))
                    .andExpect(status().isServiceUnavailable())
                    .andExpect(jsonPath("$.status").value(503));
        }
    }

    private static void assertLogsContainNone(ListAppender<ILoggingEvent> appender, String... forbiddenValues) {
        for (ILoggingEvent event : appender.list) {
            String message = event.getFormattedMessage();
            for (String forbidden : forbiddenValues) {
                assertThat(message).doesNotContain(forbidden);
            }
        }
    }

    private static final class MutableClock extends Clock {
        private Instant current;

        private MutableClock(Instant initial) {
            this.current = initial;
        }

        void advanceSeconds(long seconds) {
            this.current = this.current.plusSeconds(seconds);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return current;
        }
    }
}
