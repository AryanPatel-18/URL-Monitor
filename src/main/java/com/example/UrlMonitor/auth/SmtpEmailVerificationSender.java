package com.example.UrlMonitor.auth;

import com.example.UrlMonitor.common.ErrorMessageSanitizer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.mail.MailException;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Component;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Sends account verification emails via Spring {@link JavaMailSender} (configured for Gmail SMTP).
 *
 * <p>Active only when {@code spring.mail.username} and {@code spring.mail.password} are non-blank
 * outside the {@code test} profile. Never logs raw verification tokens or tokenized URLs.
 */
@Component
@Profile("!test")
@ConditionalOnExpression("!'${spring.mail.username:}'.isBlank() && !'${spring.mail.password:}'.isBlank()")
public class SmtpEmailVerificationSender implements EmailVerificationSender {

    private static final Logger log = LoggerFactory.getLogger(SmtpEmailVerificationSender.class);

    private final JavaMailSender mailSender;
    private final String baseUrl;
    private final String fromAddress;
    private final List<String> baseSecretsToRedact;
    private final List<String> baseEmailsToRedact;

    SmtpEmailVerificationSender(
            JavaMailSender mailSender,
            String baseUrl,
            String fromAddress,
            String mailUsername) {
        this(mailSender, baseUrl, fromAddress, mailUsername, "");
    }

    @Autowired
    public SmtpEmailVerificationSender(
            JavaMailSender mailSender,
            @Value("${monitor.app.base-url:http://localhost:8080}") String baseUrl,
            @Value("${monitor.auth.email-verification.from:}") String fromAddress,
            @Value("${spring.mail.username:}") String mailUsername,
            @Value("${spring.mail.password:}") String mailPassword) {
        this.mailSender = Objects.requireNonNull(mailSender, "mailSender must not be null");
        String trimmedBaseUrl = baseUrl == null ? "http://localhost:8080" : baseUrl.trim();
        this.baseUrl = trimmedBaseUrl.endsWith("/")
                ? trimmedBaseUrl.substring(0, trimmedBaseUrl.length() - 1)
                : trimmedBaseUrl;
        String resolvedFrom = (fromAddress != null && !fromAddress.isBlank())
                ? fromAddress.trim()
                : (mailUsername == null ? "" : mailUsername.trim());
        if (resolvedFrom.isBlank()) {
            throw new IllegalStateException("Email verification sender requires a non-blank from address");
        }
        this.fromAddress = resolvedFrom;
        this.baseSecretsToRedact = (mailPassword != null && !mailPassword.isBlank())
                ? List.of(mailPassword)
                : List.of();
        List<String> baseEmails = new ArrayList<>(2);
        baseEmails.add(resolvedFrom);
        if (mailUsername != null && !mailUsername.isBlank()) {
            baseEmails.add(mailUsername.trim());
        }
        this.baseEmailsToRedact = List.copyOf(baseEmails);
    }

    @Override
    public void sendVerificationEmail(UUID userId, String email, String verificationToken, Instant expiresAt) {
        String encodedToken = URLEncoder.encode(verificationToken, StandardCharsets.UTF_8);
        String verificationUrl = baseUrl + "/api/v1/auth/verify-email?token=" + encodedToken;

        SimpleMailMessage message = new SimpleMailMessage();
        message.setFrom(fromAddress);
        message.setTo(email);
        message.setSubject("Verify your Monitor URLs account");
        message.setText(buildBody(verificationUrl, verificationToken, expiresAt));

        try {
            mailSender.send(message);
            log.info("Verification email sent via SMTP for userId={} expiresAt={}", userId, expiresAt);
        } catch (MailException ex) {
            List<String> secrets = new ArrayList<>(baseSecretsToRedact.size() + 2);
            secrets.addAll(baseSecretsToRedact);
            if (verificationToken != null && !verificationToken.isBlank()) {
                secrets.add(verificationToken);
            }
            if (!verificationUrl.isBlank()) {
                secrets.add(verificationUrl);
            }
            List<String> emails = new ArrayList<>(baseEmailsToRedact.size() + 1);
            emails.addAll(baseEmailsToRedact);
            if (email != null && !email.isBlank()) {
                emails.add(email);
            }
            String sanitizedError = ErrorMessageSanitizer.sanitizeWithEmailRedaction(
                    ex.getMessage(),
                    secrets,
                    emails);
            log.error("Failed to send verification email via SMTP for userId={}: {}", userId, sanitizedError);
            throw new AuthException(HttpStatus.BAD_GATEWAY, "Failed to send verification email");
        }
    }

    private String buildBody(String verificationUrl, String verificationToken, Instant expiresAt) {
        return "Welcome to Monitor URLs!\n\n"
                + "Please verify your email address by opening the link below:\n"
                + verificationUrl + "\n\n"
                + "This token expires at: " + expiresAt + "\n"
                + "If you did not register for Monitor URLs, you can ignore this email.";
    }
}
