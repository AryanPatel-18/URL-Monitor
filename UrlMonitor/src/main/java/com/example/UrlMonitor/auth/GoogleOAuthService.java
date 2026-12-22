package com.example.UrlMonitor.auth;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.Objects;
import java.util.Optional;

/**
 * Stateless Google OAuth 2.0 Authorization Code + PKCE orchestration service.
 *
 * <p>Executes outbound HTTPS token exchange and JWKS verification strictly outside any database
 * transaction so slow or unavailable upstream Google endpoints cannot hold HikariCP connections.
 */
@Service
@Profile("!test")
public class GoogleOAuthService {

    private static final Logger log = LoggerFactory.getLogger(GoogleOAuthService.class);

    private final AuthProperties authProperties;
    private final GoogleOAuthClient googleOAuthClient;
    private final GoogleIdTokenVerifier googleIdTokenVerifier;
    private final UserRepository userRepository;
    private final EmailVerificationTokenStore tokenStore;
    private final JwtTokenProvider jwtTokenProvider;
    private final TransactionTemplate transactionTemplate;

    public GoogleOAuthService(
            AuthProperties authProperties,
            GoogleOAuthClient googleOAuthClient,
            GoogleIdTokenVerifier googleIdTokenVerifier,
            UserRepository userRepository,
            EmailVerificationTokenStore tokenStore,
            JwtTokenProvider jwtTokenProvider,
            PlatformTransactionManager transactionManager) {
        this.authProperties = Objects.requireNonNull(authProperties, "authProperties must not be null");
        this.googleOAuthClient = Objects.requireNonNull(googleOAuthClient, "googleOAuthClient must not be null");
        this.googleIdTokenVerifier = Objects.requireNonNull(
                googleIdTokenVerifier, "googleIdTokenVerifier must not be null");
        this.userRepository = Objects.requireNonNull(userRepository, "userRepository must not be null");
        this.tokenStore = Objects.requireNonNull(tokenStore, "tokenStore must not be null");
        this.jwtTokenProvider = Objects.requireNonNull(jwtTokenProvider, "jwtTokenProvider must not be null");
        this.transactionTemplate = new TransactionTemplate(
                Objects.requireNonNull(transactionManager, "transactionManager must not be null"));
    }

    public GoogleOAuthDtos.AuthProvidersResponse getProviders() {
        AuthProperties.Google google = authProperties.getGoogle();
        boolean configured = google.isConfigured();
        return new GoogleOAuthDtos.AuthProvidersResponse(
                true,
                new GoogleOAuthDtos.GoogleProviderInfo(configured, configured ? google.getClientId() : null));
    }

    public LoginResponse authenticateWithGoogle(GoogleOAuthDtos.GoogleLoginRequest request) {
        Objects.requireNonNull(request, "request must not be null");
        AuthProperties.Google google = authProperties.getGoogle();
        if (!google.isConfigured()) {
            throw new AuthException(HttpStatus.SERVICE_UNAVAILABLE, "Google sign-in is not enabled");
        }

        if (!google.getAllowedRedirectUris().contains(request.redirectUri())) {
            throw new AuthException(HttpStatus.BAD_REQUEST, "Redirect URI is not allowed");
        }

        // Strictly outside any DB transaction to protect the HikariCP connection pool.
        String idToken = googleOAuthClient.exchangeCodeForIdToken(
                request.code(),
                request.redirectUri(),
                request.codeVerifier());
        GoogleIdTokenVerifier.GoogleIdentity identity = googleIdTokenVerifier.verifyIdToken(idToken);

        LinkResult linkResult = persistOrLinkWithSingleRetry(identity);
        User user = linkResult.user();

        if (linkResult.revokePendingTokens()) {
            try {
                tokenStore.revokeTokensForUser(user.getId());
            } catch (RuntimeException ex) {
                log.warn("Failed to revoke pending email verification tokens after Google link for userId={}",
                        user.getId());
            }
        }

        log.info("Google OAuth sign-in succeeded for userId={} authProvider={}",
                user.getId(), user.getAuthProvider());

        String accessToken = jwtTokenProvider.generateToken(user.getId(), user.getEmail());
        return new LoginResponse(
                accessToken,
                "Bearer",
                jwtTokenProvider.getExpirationSeconds(),
                user.getId(),
                user.getEmail());
    }

    private LinkResult persistOrLinkWithSingleRetry(GoogleIdTokenVerifier.GoogleIdentity identity) {
        try {
            return executeLinkTransaction(identity);
        } catch (DataIntegrityViolationException ex) {
            log.debug("Retrying Google OAuth account lookup/link after concurrent integrity conflict");
            try {
                return executeLinkTransaction(identity);
            } catch (DataIntegrityViolationException retryEx) {
                throw new AuthException(
                        HttpStatus.CONFLICT,
                        "Account conflict occurred during Google sign-in; please retry");
            }
        }
    }

    private LinkResult executeLinkTransaction(GoogleIdTokenVerifier.GoogleIdentity identity) {
        LinkResult result = transactionTemplate.execute(status -> findOrLinkUser(identity));
        if (result == null || result.user() == null) {
            throw new IllegalStateException("Google OAuth user persistence returned null");
        }
        return result;
    }

    private LinkResult findOrLinkUser(GoogleIdTokenVerifier.GoogleIdentity identity) {
        Optional<User> bySub = userRepository.findByGoogleSub(identity.subject());
        if (bySub.isPresent()) {
            return new LinkResult(bySub.get(), false);
        }

        Optional<User> byEmail = userRepository.findByEmailIgnoreCase(identity.email());
        if (byEmail.isPresent()) {
            User existing = byEmail.get();
            if (existing.getGoogleSub() != null && !existing.getGoogleSub().equals(identity.subject())) {
                throw new AuthException(
                        HttpStatus.CONFLICT,
                        "This email is already linked to a different Google account");
            }

            if (existing.isEmailVerified()) {
                existing.setGoogleSub(identity.subject());
                if (User.PROVIDER_LOCAL.equals(existing.getAuthProvider())) {
                    existing.setAuthProvider(User.PROVIDER_BOTH);
                }
                User saved = userRepository.saveAndFlush(existing);
                return new LinkResult(saved, false);
            }

            // Pre-account-takeover defense (OAUTH-LINK Option A): clear attacker-set password hash
            // and revoke pending email verification tokens after commit.
            existing.setPasswordHash(null);
            existing.setGoogleSub(identity.subject());
            existing.setAuthProvider(User.PROVIDER_GOOGLE);
            existing.setEmailVerified(true);
            User saved = userRepository.saveAndFlush(existing);
            return new LinkResult(saved, true);
        }

        User created = User.createGoogleUser(identity.email(), identity.subject());
        User saved = userRepository.saveAndFlush(created);
        return new LinkResult(saved, false);
    }

    private record LinkResult(User user, boolean revokePendingTokens) {
    }
}
