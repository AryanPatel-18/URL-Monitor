package com.example.UrlMonitor.auth;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Instant;
import java.util.UUID;

/**
 * Safe default {@link EmailVerificationSender} when no mail transport is configured.
 *
 * <p>Never logs passwords, raw verification tokens, or verification URLs containing tokens.
 */
public class LoggingEmailVerificationSender implements EmailVerificationSender {

    private static final Logger log = LoggerFactory.getLogger(LoggingEmailVerificationSender.class);

    @Override
    public void sendVerificationEmail(UUID userId, String email, String verificationToken, Instant expiresAt) {
        log.info("Verification token issued for userId={} expiresAt={}", userId, expiresAt);
    }

    @Configuration
    static class FallbackConfiguration {
        @Bean
        @ConditionalOnMissingBean(EmailVerificationSender.class)
        LoggingEmailVerificationSender loggingEmailVerificationSender() {
            return new LoggingEmailVerificationSender();
        }
    }
}
