package com.example.UrlMonitor.auth;

import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Core authentication and email-verification orchestration.
 */
@Service
@Profile("!test")
public class AuthService {

    private static final int BCRYPT_MAX_BYTES = 72;
    private static final String DUMMY_BCRYPT_HASH =
            new BCryptPasswordEncoder().encode("dummy-password-for-timing-mitigation");
    static final String RESEND_VERIFICATION_MESSAGE =
            "If an unverified account exists for this email, a verification email has been sent.";

    private final UserRepository userRepository;
    private final EmailVerificationTokenStore tokenStore;
    private final EmailVerificationSender emailVerificationSender;
    private final PasswordEncoder passwordEncoder;
    private final JwtTokenProvider jwtTokenProvider;
    private final AuthProperties authProperties;

    public AuthService(
            UserRepository userRepository,
            EmailVerificationTokenStore tokenStore,
            EmailVerificationSender emailVerificationSender,
            PasswordEncoder passwordEncoder,
            JwtTokenProvider jwtTokenProvider,
            AuthProperties authProperties) {
        this.userRepository = Objects.requireNonNull(userRepository, "userRepository must not be null");
        this.tokenStore = Objects.requireNonNull(tokenStore, "tokenStore must not be null");
        this.emailVerificationSender = Objects.requireNonNull(
                emailVerificationSender, "emailVerificationSender must not be null");
        this.passwordEncoder = Objects.requireNonNull(passwordEncoder, "passwordEncoder must not be null");
        this.jwtTokenProvider = Objects.requireNonNull(jwtTokenProvider, "jwtTokenProvider must not be null");
        this.authProperties = Objects.requireNonNull(authProperties, "authProperties must not be null");
    }

    @Transactional
    public RegisterResponse register(RegisterRequest request) {
        String normalizedEmail = normalizeEmail(request.email());
        if (request.password().getBytes(StandardCharsets.UTF_8).length > BCRYPT_MAX_BYTES) {
            throw new AuthException(HttpStatus.BAD_REQUEST, "Password must not exceed 72 bytes");
        }
        Optional<User> existingOpt = userRepository.findByEmailIgnoreCase(normalizedEmail);
        if (existingOpt.isPresent()) {
            User existingUser = existingOpt.get();
            if (existingUser.isEmailVerified()) {
                throw AuthException.emailAlreadyExists();
            }
            issueAndSendVerificationToken(existingUser);
            return new RegisterResponse(
                    existingUser.getId(),
                    existingUser.getEmail(),
                    false,
                    "Registration successful. Please verify your email.");
        }

        String passwordHash = passwordEncoder.encode(request.password());
        User user = new User(normalizedEmail, passwordHash, false);

        User savedUser;
        try {
            savedUser = userRepository.saveAndFlush(user);
        } catch (DataIntegrityViolationException ex) {
            throw AuthException.emailAlreadyExists();
        }

        issueAndSendVerificationToken(savedUser);

        return new RegisterResponse(
                savedUser.getId(),
                savedUser.getEmail(),
                savedUser.isEmailVerified(),
                "Registration successful. Please verify your email.");
    }

    @Transactional
    public VerifyEmailResponse verifyEmail(String rawToken) {
        if (rawToken == null || rawToken.isBlank()) {
            throw AuthException.invalidVerificationToken();
        }

        UUID userId = tokenStore.consumeToken(rawToken.trim())
                .orElseThrow(AuthException::invalidVerificationToken);

        User user = userRepository.findById(userId)
                .orElseThrow(AuthException::invalidVerificationToken);

        if (!user.isEmailVerified()) {
            user.setEmailVerified(true);
            userRepository.save(user);
        }

        return new VerifyEmailResponse(
                user.getId(),
                user.getEmail(),
                true,
                "Email verified successfully.");
    }

    @Transactional(readOnly = true)
    public MessageResponse resendVerification(ResendVerificationRequest request) {
        String normalizedEmail = normalizeEmail(request.email());
        userRepository.findByEmailIgnoreCase(normalizedEmail)
                .filter(user -> !user.isEmailVerified())
                .ifPresent(this::issueAndSendVerificationToken);
        return new MessageResponse(RESEND_VERIFICATION_MESSAGE);
    }

    @Transactional(readOnly = true)
    public LoginResponse login(LoginRequest request) {
        String normalizedEmail = normalizeEmail(request.email());
        if (request.password().getBytes(StandardCharsets.UTF_8).length > BCRYPT_MAX_BYTES) {
            throw AuthException.invalidCredentials();
        }

        Optional<User> userOpt = userRepository.findByEmailIgnoreCase(normalizedEmail);
        if (userOpt.isEmpty()) {
            passwordEncoder.matches(request.password(), DUMMY_BCRYPT_HASH);
            throw AuthException.invalidCredentials();
        }

        User user = userOpt.get();
        if (user.getPasswordHash() == null) {
            passwordEncoder.matches(request.password(), DUMMY_BCRYPT_HASH);
            throw AuthException.invalidCredentials();
        }
        if (!passwordEncoder.matches(request.password(), user.getPasswordHash())) {
            throw AuthException.invalidCredentials();
        }

        if (!user.isEmailVerified()) {
            throw AuthException.emailNotVerified();
        }

        String accessToken = jwtTokenProvider.generateToken(user.getId(), user.getEmail());
        return new LoginResponse(
                accessToken,
                "Bearer",
                jwtTokenProvider.getExpirationSeconds(),
                user.getId(),
                user.getEmail());
    }

    private void issueAndSendVerificationToken(User user) {
        Duration ttl = Duration.ofSeconds(authProperties.getEmailVerification().getTtlSeconds());
        String token = tokenStore.createToken(user.getId(), ttl);
        Instant expiresAt = Instant.now().plus(ttl);
        emailVerificationSender.sendVerificationEmail(user.getId(), user.getEmail(), token, expiresAt);
    }

    private static String normalizeEmail(String email) {
        if (email == null) {
            throw new IllegalArgumentException("Email is required");
        }
        return email.trim().toLowerCase(Locale.ROOT);
    }
}
