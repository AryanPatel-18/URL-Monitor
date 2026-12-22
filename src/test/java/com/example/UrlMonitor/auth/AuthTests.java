package com.example.UrlMonitor.auth;

import io.jsonwebtoken.ExpiredJwtException;
import io.jsonwebtoken.JwtException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.core.Authentication;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.security.web.FilterChainProxy;
import org.springframework.security.web.util.matcher.RequestMatcher;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.ObjectMapper;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class AuthTests {

    private static final String TEST_JWT_SECRET =
            "test-only-super-secret-signing-key-at-least-32-bytes";

    private static AuthProperties defaultAuthProperties() {
        AuthProperties props = new AuthProperties();
        props.getJwt().setSecret(TEST_JWT_SECRET);
        props.getJwt().setExpirationSeconds(1800L);
        props.getJwt().setIssuer("monitor-urls");
        props.getEmailVerification().setTtlSeconds(3600L);
        return props;
    }

    @Nested
    class AuthServiceTests {

        private UserRepository userRepository;
        private InMemoryTokenStore tokenStore;
        private CapturingVerificationSender verificationSender;
        private PasswordEncoder passwordEncoder;
        private JwtTokenProvider jwtTokenProvider;
        private AuthProperties authProperties;
        private AuthService authService;

        @BeforeEach
        void setUp() {
            userRepository = mock(UserRepository.class);
            tokenStore = new InMemoryTokenStore();
            verificationSender = new CapturingVerificationSender();
            passwordEncoder = new BCryptPasswordEncoder();
            authProperties = defaultAuthProperties();
            jwtTokenProvider = new JwtTokenProvider(authProperties);
            authService = new AuthService(
                    userRepository,
                    tokenStore,
                    verificationSender,
                    passwordEncoder,
                    jwtTokenProvider,
                    authProperties);
        }

        @Test
        void registerHashesPasswordWithBCryptSavesUnverifiedUserAndIssuesToken() {
            when(userRepository.existsByEmailIgnoreCase("user@example.com")).thenReturn(false);
            when(userRepository.saveAndFlush(any(User.class))).thenAnswer(inv -> {
                User u = inv.getArgument(0);
                u.setId(UUID.randomUUID());
                return u;
            });

            RegisterResponse response = authService.register(
                    new RegisterRequest("  User@Example.COM ", "StrongPass123!"));

            ArgumentCaptor<User> userCaptor = ArgumentCaptor.forClass(User.class);
            verify(userRepository).saveAndFlush(userCaptor.capture());
            User saved = userCaptor.getValue();

            assertThat(saved.getEmail()).isEqualTo("user@example.com");
            assertThat(saved.isEmailVerified()).isFalse();
            assertThat(saved.getPasswordHash()).isNotEqualTo("StrongPass123!");
            assertThat(saved.getPasswordHash()).startsWith("$2");
            assertThat(passwordEncoder.matches("StrongPass123!", saved.getPasswordHash())).isTrue();

            assertThat(response.userId()).isEqualTo(saved.getId());
            assertThat(response.email()).isEqualTo("user@example.com");
            assertThat(response.emailVerified()).isFalse();
            assertThat(verificationSender.lastToken).isNotBlank();
            assertThat(verificationSender.lastUserId).isEqualTo(saved.getId());
            assertThat(tokenStore.lastTtl).isEqualTo(Duration.ofSeconds(3600));
        }

        @Test
        void registerRejectsDuplicateVerifiedEmailWithConflict() {
            User existing = new User("user@example.com", passwordEncoder.encode("StrongPass123!"), true);
            existing.setId(UUID.randomUUID());
            when(userRepository.findByEmailIgnoreCase("user@example.com")).thenReturn(Optional.of(existing));

            assertThatThrownBy(() -> authService.register(
                    new RegisterRequest("USER@example.com", "StrongPass123!")))
                    .isInstanceOf(AuthException.class)
                    .extracting(ex -> ((AuthException) ex).getStatus())
                    .isEqualTo(HttpStatus.CONFLICT);

            verify(userRepository, never()).saveAndFlush(any());
        }

        @Test
        void registerResendsVerificationLinkWhenExistingEmailIsUnverified() {
            UUID userId = UUID.randomUUID();
            User existing = new User("user@example.com", passwordEncoder.encode("StrongPass123!"), false);
            existing.setId(userId);
            String oldToken = tokenStore.createToken(userId, Duration.ofSeconds(3600));
            when(userRepository.findByEmailIgnoreCase("user@example.com")).thenReturn(Optional.of(existing));

            RegisterResponse response = authService.register(
                    new RegisterRequest("USER@example.com", "AnotherPass123!"));

            assertThat(response.userId()).isEqualTo(userId);
            assertThat(response.email()).isEqualTo("user@example.com");
            assertThat(response.emailVerified()).isFalse();
            assertThat(response.message()).isEqualTo("Registration successful. Please verify your email.");
            verify(userRepository, never()).saveAndFlush(any());
            assertThat(verificationSender.lastUserId).isEqualTo(userId);
            assertThat(verificationSender.lastToken).isNotBlank().isNotEqualTo(oldToken);
            assertThat(tokenStore.consumeToken(oldToken)).isEmpty();
            assertThat(tokenStore.consumeToken(verificationSender.lastToken)).contains(userId);
        }

        @Test
        void registerTranslatesUniqueConstraintViolationToConflict() {
            when(userRepository.findByEmailIgnoreCase("user@example.com")).thenReturn(Optional.empty());
            when(userRepository.saveAndFlush(any(User.class)))
                    .thenThrow(new DataIntegrityViolationException("duplicate email"));

            assertThatThrownBy(() -> authService.register(
                    new RegisterRequest("user@example.com", "StrongPass123!")))
                    .isInstanceOf(AuthException.class)
                    .extracting(ex -> ((AuthException) ex).getStatus())
                    .isEqualTo(HttpStatus.CONFLICT);
        }

        @Test
        void verifyEmailConsumesSingleUseTokenAndMarksUserVerified() {
            UUID userId = UUID.randomUUID();
            User user = new User("user@example.com", passwordEncoder.encode("StrongPass123!"), false);
            user.setId(userId);
            String token = tokenStore.createToken(userId, Duration.ofSeconds(3600));

            when(userRepository.findById(userId)).thenReturn(Optional.of(user));
            when(userRepository.save(any(User.class))).thenAnswer(inv -> inv.getArgument(0));

            VerifyEmailResponse response = authService.verifyEmail(token);

            assertThat(response.userId()).isEqualTo(userId);
            assertThat(response.emailVerified()).isTrue();
            assertThat(user.isEmailVerified()).isTrue();

            assertThatThrownBy(() -> authService.verifyEmail(token))
                    .isInstanceOf(AuthException.class)
                    .extracting(ex -> ((AuthException) ex).getStatus())
                    .isEqualTo(HttpStatus.BAD_REQUEST);
        }

        @Test
        void verifyEmailRejectsBlankOrInvalidToken() {
            assertThatThrownBy(() -> authService.verifyEmail(" "))
                    .isInstanceOf(AuthException.class)
                    .extracting(ex -> ((AuthException) ex).getStatus())
                    .isEqualTo(HttpStatus.BAD_REQUEST);

            assertThatThrownBy(() -> authService.verifyEmail("nonexistent-token"))
                    .isInstanceOf(AuthException.class)
                    .extracting(ex -> ((AuthException) ex).getStatus())
                    .isEqualTo(HttpStatus.BAD_REQUEST);
        }

        @Test
        void resendVerificationIssuesFreshTokenForUnverifiedUserWithUniformMessage() {
            UUID userId = UUID.randomUUID();
            User user = new User("user@example.com", "hash", false);
            user.setId(userId);
            when(userRepository.findByEmailIgnoreCase("user@example.com")).thenReturn(Optional.of(user));

            MessageResponse response = authService.resendVerification(
                    new ResendVerificationRequest("User@Example.com"));

            assertThat(response.message()).isEqualTo(AuthService.RESEND_VERIFICATION_MESSAGE);
            assertThat(verificationSender.lastUserId).isEqualTo(userId);
            assertThat(verificationSender.lastToken).isNotBlank();
            assertThat(tokenStore.lastTtl).isEqualTo(Duration.ofSeconds(3600));
        }

        @Test
        void resendVerificationReturnsUniformOkForAlreadyVerifiedAccountWithoutIssuingToken() {
            User user = new User("user@example.com", "hash", true);
            user.setId(UUID.randomUUID());
            when(userRepository.findByEmailIgnoreCase("user@example.com")).thenReturn(Optional.of(user));

            MessageResponse response = authService.resendVerification(
                    new ResendVerificationRequest("user@example.com"));

            assertThat(response.message()).isEqualTo(AuthService.RESEND_VERIFICATION_MESSAGE);
            assertThat(verificationSender.lastToken).isNull();
        }

        @Test
        void resendVerificationHandlesUnknownEmailSafelyWithoutIssuingToken() {
            when(userRepository.findByEmailIgnoreCase("missing@example.com")).thenReturn(Optional.empty());

            MessageResponse response = authService.resendVerification(
                    new ResendVerificationRequest("missing@example.com"));

            assertThat(response.message()).isEqualTo(AuthService.RESEND_VERIFICATION_MESSAGE);
            assertThat(verificationSender.lastToken).isNull();
        }

        @Test
        void loginSucceedsForVerifiedUserAndReturns30MinuteBearerJwt() {
            UUID userId = UUID.randomUUID();
            User user = new User("user@example.com", passwordEncoder.encode("StrongPass123!"), true);
            user.setId(userId);
            when(userRepository.findByEmailIgnoreCase("user@example.com")).thenReturn(Optional.of(user));

            LoginResponse response = authService.login(
                    new LoginRequest("User@Example.COM", "StrongPass123!"));

            assertThat(response.tokenType()).isEqualTo("Bearer");
            assertThat(response.expiresInSeconds()).isEqualTo(1800L);
            assertThat(response.userId()).isEqualTo(userId);
            assertThat(response.email()).isEqualTo("user@example.com");

            JwtTokenProvider.JwtPrincipal principal = jwtTokenProvider.parseAndValidate(response.accessToken());
            assertThat(principal.userId()).isEqualTo(userId);
            assertThat(principal.email()).isEqualTo("user@example.com");
        }

        @Test
        void loginRejectsUnverifiedUserWithForbidden() {
            User user = new User("user@example.com", passwordEncoder.encode("StrongPass123!"), false);
            user.setId(UUID.randomUUID());
            when(userRepository.findByEmailIgnoreCase("user@example.com")).thenReturn(Optional.of(user));

            assertThatThrownBy(() -> authService.login(
                    new LoginRequest("user@example.com", "StrongPass123!")))
                    .isInstanceOf(AuthException.class)
                    .extracting(ex -> ((AuthException) ex).getStatus())
                    .isEqualTo(HttpStatus.FORBIDDEN);
        }

        @Test
        void loginRejectsBadCredentialsWithUnauthorized() {
            User user = new User("user@example.com", passwordEncoder.encode("StrongPass123!"), true);
            user.setId(UUID.randomUUID());
            when(userRepository.findByEmailIgnoreCase("user@example.com")).thenReturn(Optional.of(user));

            assertThatThrownBy(() -> authService.login(
                    new LoginRequest("user@example.com", "WrongPassword!")))
                    .isInstanceOf(AuthException.class)
                    .extracting(ex -> ((AuthException) ex).getStatus())
                    .isEqualTo(HttpStatus.UNAUTHORIZED);
        }

        @Test
        void loginPerformsDummyBcryptCheckWhenUserMissingAndRejectsOver72BytePasswordWithUnauthorized() {
            PasswordEncoder spyEncoder = spy(new BCryptPasswordEncoder());
            AuthService timingSafeService = new AuthService(
                    userRepository,
                    tokenStore,
                    verificationSender,
                    spyEncoder,
                    jwtTokenProvider,
                    authProperties);

            when(userRepository.findByEmailIgnoreCase("absent@example.com")).thenReturn(Optional.empty());

            assertThatThrownBy(() -> timingSafeService.login(
                    new LoginRequest("absent@example.com", "WrongPassword!")))
                    .isInstanceOf(AuthException.class)
                    .extracting(ex -> ((AuthException) ex).getStatus())
                    .isEqualTo(HttpStatus.UNAUTHORIZED);
            verify(spyEncoder).matches(eq("WrongPassword!"), anyString());

            String over72Utf8Bytes = "\u00e9".repeat(37); // 37 chars * 2 UTF-8 bytes = 74 bytes
            assertThatThrownBy(() -> timingSafeService.login(
                    new LoginRequest("user@example.com", over72Utf8Bytes)))
                    .isInstanceOf(AuthException.class)
                    .extracting(ex -> ((AuthException) ex).getStatus())
                    .isEqualTo(HttpStatus.UNAUTHORIZED);
        }

        @Test
        void loginRejectsGoogleOnlyUserWithUnauthorizedUsingDummyBcryptCheck() {
            PasswordEncoder spyEncoder = spy(new BCryptPasswordEncoder());
            AuthService timingSafeService = new AuthService(
                    userRepository,
                    tokenStore,
                    verificationSender,
                    spyEncoder,
                    jwtTokenProvider,
                    authProperties);

            User googleUser = User.createGoogleUser("google@example.com", "g-sub-123");
            googleUser.setId(UUID.randomUUID());

            assertThat(googleUser.getPasswordHash()).isNull();
            assertThat(googleUser.getGoogleSub()).isEqualTo("g-sub-123");
            assertThat(googleUser.getAuthProvider()).isEqualTo(User.PROVIDER_GOOGLE);
            assertThat(googleUser.isEmailVerified()).isTrue();
            assertThat(googleUser.toString()).doesNotContain("g-sub-123");

            when(userRepository.findByEmailIgnoreCase("google@example.com")).thenReturn(Optional.of(googleUser));

            assertThatThrownBy(() -> timingSafeService.login(
                    new LoginRequest("google@example.com", "AnyPassword123!")))
                    .isInstanceOf(AuthException.class)
                    .satisfies(ex -> {
                        AuthException authEx = (AuthException) ex;
                        assertThat(authEx.getStatus()).isEqualTo(HttpStatus.UNAUTHORIZED);
                        assertThat(authEx.getMessage()).isEqualTo("Invalid email or password");
                    });
            verify(spyEncoder).matches(eq("AnyPassword123!"), anyString());
        }
    }

    @Nested
    class RedisEmailVerificationTokenStoreTests {

        private StringRedisTemplate redisTemplate;
        private ValueOperations<String, String> valueOperations;
        private RedisEmailVerificationTokenStore store;

        @BeforeEach
        @SuppressWarnings("unchecked")
        void setUp() {
            redisTemplate = mock(StringRedisTemplate.class);
            valueOperations = mock(ValueOperations.class);
            when(redisTemplate.opsForValue()).thenReturn(valueOperations);
            store = new RedisEmailVerificationTokenStore(redisTemplate);
        }

        @Test
        void createTokenUsesCsprngAndStoresKeyWithConfiguredTtl() {
            UUID userId = UUID.randomUUID();
            Duration ttl = Duration.ofSeconds(3600);
            String userKey = RedisEmailVerificationTokenStore.USER_KEY_PREFIX + userId;
            String ttlMillis = String.valueOf(ttl.toMillis());

            String token1 = store.createToken(userId, ttl);
            String token2 = store.createToken(userId, ttl);

            assertThat(token1).isNotBlank().hasSizeGreaterThanOrEqualTo(43);
            assertThat(token2).isNotEqualTo(token1);
            verify(redisTemplate).execute(
                    eq(RedisEmailVerificationTokenStore.SWAP_USER_TOKEN_SCRIPT),
                    eq(List.of(userKey, RedisEmailVerificationTokenStore.KEY_PREFIX + token1)),
                    eq(userId.toString()),
                    eq(token1),
                    eq(RedisEmailVerificationTokenStore.KEY_PREFIX),
                    eq(ttlMillis));
            verify(redisTemplate).execute(
                    eq(RedisEmailVerificationTokenStore.SWAP_USER_TOKEN_SCRIPT),
                    eq(List.of(userKey, RedisEmailVerificationTokenStore.KEY_PREFIX + token2)),
                    eq(userId.toString()),
                    eq(token2),
                    eq(RedisEmailVerificationTokenStore.KEY_PREFIX),
                    eq(ttlMillis));
        }

        @Test
        void consumeTokenReadsAndDeletesAtomicallyForSingleUse() {
            UUID userId = UUID.randomUUID();
            String token = "sample-token";
            String key = RedisEmailVerificationTokenStore.KEY_PREFIX + token;
            when(valueOperations.getAndDelete(key))
                    .thenReturn(userId.toString())
                    .thenReturn(null);

            assertThat(store.consumeToken(token)).contains(userId);
            assertThat(store.consumeToken(token)).isEmpty();
        }

        @Test
        void consumeTokenRejectsBlankOrExpiredTokens() {
            assertThat(store.consumeToken("  ")).isEmpty();
            verify(valueOperations, never()).getAndDelete(anyString());

            when(valueOperations.getAndDelete(RedisEmailVerificationTokenStore.KEY_PREFIX + "expired"))
                    .thenReturn(null);
            assertThat(store.consumeToken("expired")).isEmpty();
        }

        @Test
        void revokeTokensForUserDeletesTokenAndUserKeysAndNoOpsWhenAbsent() {
            UUID userId = UUID.randomUUID();
            String userKey = RedisEmailVerificationTokenStore.USER_KEY_PREFIX + userId;
            when(valueOperations.getAndDelete(userKey)).thenReturn("  pending-token  ");

            store.revokeTokensForUser(userId);

            verify(valueOperations).getAndDelete(userKey);
            verify(redisTemplate).delete(RedisEmailVerificationTokenStore.KEY_PREFIX + "pending-token");

            UUID missingUserId = UUID.randomUUID();
            String missingUserKey = RedisEmailVerificationTokenStore.USER_KEY_PREFIX + missingUserId;
            when(valueOperations.getAndDelete(missingUserKey)).thenReturn(null);

            store.revokeTokensForUser(missingUserId);

            verify(valueOperations).getAndDelete(missingUserKey);
            verify(redisTemplate, never()).delete(eq(RedisEmailVerificationTokenStore.KEY_PREFIX));

            UUID blankTokenUserId = UUID.randomUUID();
            String blankTokenUserKey = RedisEmailVerificationTokenStore.USER_KEY_PREFIX + blankTokenUserId;
            when(valueOperations.getAndDelete(blankTokenUserKey)).thenReturn("   ");

            store.revokeTokensForUser(blankTokenUserId);

            verify(valueOperations).getAndDelete(blankTokenUserKey);

            store.revokeTokensForUser(null);
        }
    }

    @Nested
    class JwtTokenProviderTests {

        @Test
        void validatesClaimsAndEnforces30MinuteExpiration() {
            MutableClock clock = new MutableClock(Instant.parse("2026-11-28T22:00:00Z"));
            JwtTokenProvider provider = new JwtTokenProvider(defaultAuthProperties(), clock);
            UUID userId = UUID.randomUUID();

            String token = provider.generateToken(userId, "user@example.com");

            clock.advanceSeconds(1799);
            JwtTokenProvider.JwtPrincipal valid = provider.parseAndValidate(token);
            assertThat(valid.userId()).isEqualTo(userId);
            assertThat(valid.email()).isEqualTo("user@example.com");

            clock.advanceSeconds(2);
            assertThatThrownBy(() -> provider.parseAndValidate(token))
                    .isInstanceOf(ExpiredJwtException.class);
        }

        @Test
        void rejectsTamperedTokenWrongIssuerAndMissingSecret() {
            JwtTokenProvider provider = new JwtTokenProvider(defaultAuthProperties());
            String token = provider.generateToken(UUID.randomUUID(), "user@example.com");
            String tampered = token.substring(0, token.length() - 4) + "AAAA";

            assertThatThrownBy(() -> provider.parseAndValidate(tampered))
                    .isInstanceOf(JwtException.class);

            AuthProperties otherIssuerProps = defaultAuthProperties();
            otherIssuerProps.getJwt().setIssuer("different-issuer");
            JwtTokenProvider otherIssuerProvider = new JwtTokenProvider(otherIssuerProps);
            assertThatThrownBy(() -> otherIssuerProvider.parseAndValidate(token))
                    .isInstanceOf(JwtException.class);

            AuthProperties blankSecretProps = new AuthProperties();
            JwtTokenProvider unconfigured = new JwtTokenProvider(blankSecretProps);
            assertThatThrownBy(() -> unconfigured.generateToken(UUID.randomUUID(), "user@example.com"))
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @Nested
    @WebMvcTest(controllers = {AuthController.class, TestProtectedEndpoint.class})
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
    class AuthWebMvcAndSecurityTests {

        @Autowired
        private MockMvc mockMvc;

        @Autowired
        private ObjectMapper objectMapper;

        @Autowired
        private JwtTokenProvider jwtTokenProvider;

        @Autowired
        private FilterChainProxy springSecurityFilterChain;

        @MockitoBean
        private AuthService authService;

        @Test
        void protectedEndpointReturns401JsonWhenUnauthenticatedOrInvalidJwt() throws Exception {
            mockMvc.perform(get("/api/v1/test-protected"))
                    .andExpect(status().isUnauthorized())
                    .andExpect(jsonPath("$.status").value(401))
                    .andExpect(jsonPath("$.message").value("Authentication required"))
                    .andExpect(jsonPath("$.path").value("/api/v1/test-protected"));

            mockMvc.perform(get("/api/v1/test-protected")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer invalid.jwt.token"))
                    .andExpect(status().isUnauthorized())
                    .andExpect(jsonPath("$.status").value(401));
        }

        @Test
        void protectedEndpointAcceptsValidJwtAndSetsUuidPrincipalContract() throws Exception {
            UUID userId = UUID.randomUUID();
            String token = jwtTokenProvider.generateToken(userId, "user@example.com");

            mockMvc.perform(get("/api/v1/test-protected")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + token))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.principalName").value(userId.toString()))
                    .andExpect(jsonPath("$.role").value("ROLE_USER"));
        }

        @Test
        void registerVerifyResendAndLoginEndpointsReturnExpectedStatusesAndErrors() throws Exception {
            UUID userId = UUID.randomUUID();

            when(authService.register(any(RegisterRequest.class)))
                    .thenReturn(new RegisterResponse(userId, "user@example.com", false, "Registered"));

            mockMvc.perform(post("/api/v1/auth/register")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(
                                    new RegisterRequest("user@example.com", "StrongPass123!"))))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.userId").value(userId.toString()))
                    .andExpect(jsonPath("$.emailVerified").value(false));

            mockMvc.perform(post("/api/v1/auth/register")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(
                                    new RegisterRequest("not-an-email", "short"))))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status").value(400))
                    .andExpect(jsonPath("$.fieldErrors").isArray());

            when(authService.register(any(RegisterRequest.class)))
                    .thenThrow(AuthException.emailAlreadyExists());

            mockMvc.perform(post("/api/v1/auth/register")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(
                                    new RegisterRequest("user@example.com", "StrongPass123!"))))
                    .andExpect(status().isConflict())
                    .andExpect(jsonPath("$.status").value(409));

            when(authService.verifyEmail("valid-token"))
                    .thenReturn(new VerifyEmailResponse(userId, "user@example.com", true, "Verified"));
            when(authService.verifyEmail("bad-token"))
                    .thenThrow(AuthException.invalidVerificationToken());

            mockMvc.perform(get("/api/v1/auth/verify-email").param("token", "valid-token"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.emailVerified").value(true));

            mockMvc.perform(post("/api/v1/auth/verify-email")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(new VerifyEmailRequest("valid-token"))))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.emailVerified").value(true));

            mockMvc.perform(post("/api/v1/auth/verify-email").param("token", "bad-token"))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status").value(400));

            mockMvc.perform(get("/api/v1/auth/verify-email"))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status").value(400));

            mockMvc.perform(post("/api/v1/auth/verify-email")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{}"))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status").value(400));

            when(authService.resendVerification(any(ResendVerificationRequest.class)))
                    .thenReturn(new MessageResponse(AuthService.RESEND_VERIFICATION_MESSAGE));

            mockMvc.perform(post("/api/v1/auth/resend-verification")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(
                                    new ResendVerificationRequest("user@example.com"))))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.message").value(AuthService.RESEND_VERIFICATION_MESSAGE));

            when(authService.login(any(LoginRequest.class)))
                    .thenReturn(new LoginResponse("jwt-token", "Bearer", 1800L, userId, "user@example.com"));

            mockMvc.perform(post("/api/v1/auth/login")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(
                                    new LoginRequest("user@example.com", "StrongPass123!"))))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.accessToken").value("jwt-token"))
                    .andExpect(jsonPath("$.tokenType").value("Bearer"))
                    .andExpect(jsonPath("$.expiresInSeconds").value(1800));

            mockMvc.perform(post("/api/v1/auth/login")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(
                                    new LoginRequest("user@example.com", "p".repeat(73)))))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status").value(400))
                    .andExpect(jsonPath("$.fieldErrors").isArray());

            mockMvc.perform(post("/api/v1/auth/login")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(
                                    new LoginRequest("a".repeat(250) + "@example.com", "StrongPass123!"))))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status").value(400));

            when(authService.login(any(LoginRequest.class)))
                    .thenThrow(AuthException.invalidCredentials());

            mockMvc.perform(post("/api/v1/auth/login")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(
                                    new LoginRequest("user@example.com", "WrongPass123!"))))
                    .andExpect(status().isUnauthorized())
                    .andExpect(jsonPath("$.status").value(401));

            when(authService.login(any(LoginRequest.class)))
                    .thenThrow(AuthException.emailNotVerified());

            mockMvc.perform(post("/api/v1/auth/login")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(
                                    new LoginRequest("user@example.com", "StrongPass123!"))))
                    .andExpect(status().isForbidden())
                    .andExpect(jsonPath("$.status").value(403));
        }

        @Test
        void securityConfigAccessDeniedHandlerWrites403Json() throws Exception {
            UUID userId = UUID.randomUUID();
            String token = jwtTokenProvider.generateToken(userId, "user@example.com");

            MockHttpServletRequest request = new MockHttpServletRequest("GET", "/api/v1/test-protected");
            request.setServletPath("/api/v1/test-protected");
            request.addHeader(HttpHeaders.AUTHORIZATION, "Bearer " + token);
            MockHttpServletResponse response = new MockHttpServletResponse();

            springSecurityFilterChain.doFilter(request, response, (req, res) -> {
                throw new AccessDeniedException("Forbidden");
            });

            assertThat(response.getStatus()).isEqualTo(403);
            assertThat(response.getContentType()).startsWith(MediaType.APPLICATION_JSON_VALUE);
            assertThat(response.getContentAsString())
                    .contains("\"status\":403")
                    .contains("\"message\":\"Access denied\"")
                    .contains("\"path\":\"/api/v1/test-protected\"");
        }

        @Test
        void actuatorHealthRemainsPublicWhilePrometheusAndInfoRequireAuthentication() throws Exception {
            mockMvc.perform(get("/actuator/health"))
                    .andExpect(status().isOk());
            mockMvc.perform(get("/actuator/prometheus"))
                    .andExpect(status().isUnauthorized());
            mockMvc.perform(get("/actuator/info"))
                    .andExpect(status().isUnauthorized());

            String token = jwtTokenProvider.generateToken(UUID.randomUUID(), "metrics@example.com");
            mockMvc.perform(get("/actuator/prometheus")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + token))
                    .andExpect(status().isOk());
            mockMvc.perform(get("/actuator/info")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + token))
                    .andExpect(status().isOk());
        }

        @Test
        void actuatorPrometheusRemainsProtectedWhenManagementPortNotDistinct() throws Exception {
            mockMvc.perform(get("/actuator/prometheus")
                            .with(req -> {
                                req.setLocalPort(8080);
                                return req;
                            }))
                    .andExpect(status().isUnauthorized());

            mockMvc.perform(get("/actuator/prometheus")
                            .with(req -> {
                                req.setLocalPort(9091);
                                return req;
                            }))
                    .andExpect(status().isUnauthorized());

            for (String mgmtPort : new String[]{null, "8080", "0", "-1"}) {
                MockEnvironment env = new MockEnvironment().withProperty("server.port", "8080");
                if (mgmtPort != null) {
                    env.withProperty("management.server.port", mgmtPort);
                }
                RequestMatcher matcher = SecurityConfig.prometheusManagementPortMatcher(env);

                MockHttpServletRequest port8080Request = new MockHttpServletRequest("GET", "/actuator/prometheus");
                port8080Request.setLocalPort(8080);
                MockHttpServletRequest port9091Request = new MockHttpServletRequest("GET", "/actuator/prometheus");
                port9091Request.setLocalPort(9091);

                assertThat(matcher.matches(port8080Request)).isFalse();
                assertThat(matcher.matches(port9091Request)).isFalse();
            }
        }
    }

    @Nested
    @WebMvcTest(controllers = {AuthController.class, TestProtectedEndpoint.class})
    @Import({
            SecurityConfig.class,
            JwtTokenProvider.class,
            JwtAuthenticationFilter.class,
            AuthExceptionHandler.class
    })
    @TestPropertySource(properties = {
            "monitor.auth.jwt.secret=test-only-super-secret-signing-key-at-least-32-bytes",
            "monitor.auth.jwt.expiration-seconds=1800",
            "monitor.auth.jwt.issuer=monitor-urls",
            "server.port=8080",
            "management.server.port=9091"
    })
    class ManagementPortPrometheusSecurityTests {

        @Autowired
        private MockMvc mockMvc;

        @Autowired
        private JwtTokenProvider jwtTokenProvider;

        @MockitoBean
        private AuthService authService;

        @Test
        void permitsPrometheusOnlyOnDistinctManagementPortWhileKeepingAppPortAndInfoProtected() throws Exception {
            mockMvc.perform(get("/actuator/prometheus")
                            .with(req -> {
                                req.setLocalPort(8080);
                                return req;
                            }))
                    .andExpect(status().isUnauthorized());

            mockMvc.perform(get("/actuator/prometheus")
                            .with(req -> {
                                req.setLocalPort(9091);
                                return req;
                            }))
                    .andExpect(status().isOk());

            mockMvc.perform(get("/actuator/info")
                            .with(req -> {
                                req.setLocalPort(9091);
                                return req;
                            }))
                    .andExpect(status().isUnauthorized());

            mockMvc.perform(get("/api/v1/test-protected")
                            .with(req -> {
                                req.setLocalPort(9091);
                                return req;
                            }))
                    .andExpect(status().isUnauthorized());

            String token = jwtTokenProvider.generateToken(UUID.randomUUID(), "metrics@example.com");
            mockMvc.perform(get("/actuator/prometheus")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                            .with(req -> {
                                req.setLocalPort(8080);
                                return req;
                            }))
                    .andExpect(status().isOk());

            mockMvc.perform(get("/actuator/info")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                            .with(req -> {
                                req.setLocalPort(9091);
                                return req;
                            }))
                    .andExpect(status().isOk());
        }
    }

    @RestController
    static class TestProtectedEndpoint {
        @GetMapping("/api/v1/test-protected")
        public Map<String, String> protectedCheck(Authentication authentication) {
            String role = authentication.getAuthorities().iterator().next().getAuthority();
            return Map.of(
                    "principalName", authentication.getName(),
                    "role", role);
        }

        @GetMapping({"/actuator/health", "/actuator/prometheus", "/actuator/info"})
        public Map<String, String> actuatorStub() {
            return Map.of("status", "UP");
        }
    }

    private static final class InMemoryTokenStore implements EmailVerificationTokenStore {
        private final Map<String, UUID> tokens = new ConcurrentHashMap<>();
        private Duration lastTtl;

        @Override
        public String createToken(UUID userId, Duration ttl) {
            this.lastTtl = ttl;
            tokens.entrySet().removeIf(entry -> entry.getValue().equals(userId));
            String token = UUID.randomUUID().toString();
            tokens.put(token, userId);
            return token;
        }

        @Override
        public Optional<UUID> consumeToken(String token) {
            return Optional.ofNullable(tokens.remove(token));
        }
    }

    private static final class CapturingVerificationSender implements EmailVerificationSender {
        private UUID lastUserId;
        private String lastToken;

        @Override
        public void sendVerificationEmail(UUID userId, String email, String verificationToken, Instant expiresAt) {
            this.lastUserId = userId;
            this.lastToken = verificationToken;
        }
    }

    private static final class MutableClock extends Clock {
        private final AtomicReference<Instant> current;

        private MutableClock(Instant initial) {
            this.current = new AtomicReference<>(initial);
        }

        void advanceSeconds(long seconds) {
            current.updateAndGet(instant -> instant.plusSeconds(seconds));
        }

        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return current.get();
        }
    }
}
