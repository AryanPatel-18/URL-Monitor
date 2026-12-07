package com.example.UrlMonitor.notification;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Profile;
import org.springframework.core.env.Environment;
import org.springframework.core.type.AnnotatedTypeMetadata;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Sends incident notifications via Spring {@link JavaMailSender} when SMTP host, username, and
 * password are configured outside the {@code test} profile (Phase 6: N-1, N-2, N-3).
 *
 * <p>Never logs recipient email addresses or SMTP credentials.
 */
@Component
@Profile("!test")
@Conditional(SmtpEmailSender.SmtpConfiguredCondition.class)
public class SmtpEmailSender implements EmailSender {

    static final class SmtpConfiguredCondition implements Condition {
        @Override
        public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
            Environment env = context.getEnvironment();
            return StringUtils.hasText(env.getProperty("spring.mail.host"))
                    && StringUtils.hasText(env.getProperty("spring.mail.username"))
                    && StringUtils.hasText(env.getProperty("spring.mail.password"));
        }
    }

    private static final Logger log = LoggerFactory.getLogger(SmtpEmailSender.class);

    private final JavaMailSender mailSender;
    private final String fromAddress;
    private final List<String> baseSecretsToRedact;
    private final List<String> baseAddressLiteralsToRedact;

    public SmtpEmailSender(
            JavaMailSender mailSender,
            NotificationProperties properties,
            @Value("${monitor.auth.email-verification.from:}") String authFromAddress,
            @Value("${spring.mail.username:}") String mailUsername,
            @Value("${spring.mail.password:}") String mailPassword) {
        this.mailSender = Objects.requireNonNull(mailSender, "mailSender must not be null");
        Objects.requireNonNull(properties, "properties must not be null");

        String resolvedFrom = firstNonBlank(properties.getFrom(), authFromAddress, mailUsername);
        if (resolvedFrom.isBlank()) {
            throw new IllegalStateException("Notification SMTP sender requires a non-blank from address");
        }
        this.fromAddress = resolvedFrom;
        this.baseSecretsToRedact = (mailPassword != null && !mailPassword.isBlank())
                ? List.of(mailPassword)
                : List.of();
        List<String> addressLiterals = new ArrayList<>(2);
        addressLiterals.add(resolvedFrom);
        if (mailUsername != null && !mailUsername.isBlank()) {
            addressLiterals.add(mailUsername.trim());
        }
        this.baseAddressLiteralsToRedact = List.copyOf(addressLiterals);
    }

    @Override
    public EmailDeliveryResult send(NotificationContext context) {
        Objects.requireNonNull(context, "context must not be null");
        if (context.recipientEmail() == null || context.recipientEmail().isBlank()) {
            return EmailDeliveryResult.permanentFailure("missing_recipient", "Recipient email address is blank");
        }

        String recipient = context.recipientEmail().trim();
        SimpleMailMessage message = new SimpleMailMessage();
        message.setFrom(fromAddress);
        message.setTo(recipient);
        message.setSubject(EmailSender.formatSubject(context));
        message.setText(EmailSender.formatBody(context));

        try {
            mailSender.send(message);
            log.info(
                    "Notification email sent via SMTP eventId={} incidentId={} monitorRequestId={} userId={} type={}",
                    context.eventId(),
                    context.incidentId(),
                    context.monitorRequestId(),
                    context.userId(),
                    context.notificationType()
            );
            return EmailDeliveryResult.success();
        } catch (RuntimeException ex) {
            NotificationMailExceptionClassifier.Classification classification =
                    NotificationMailExceptionClassifier.classify(ex);
            String sanitizedError = sanitizeErrorMessage(ex, recipient);
            boolean retryable = classification.kind() == NotificationMailExceptionClassifier.FailureKind.TRANSIENT;

            log.warn(
                    "Failed to send notification email via SMTP eventId={} incidentId={} userId={} type={} reason={} retryable={} error={}",
                    context.eventId(),
                    context.incidentId(),
                    context.userId(),
                    context.notificationType(),
                    classification.reasonCode(),
                    retryable,
                    sanitizedError
            );

            return retryable
                    ? EmailDeliveryResult.retryableFailure(classification.reasonCode(), sanitizedError)
                    : EmailDeliveryResult.permanentFailure(classification.reasonCode(), sanitizedError);
        }
    }

    private String sanitizeErrorMessage(Throwable ex, String recipient) {
        String fallback = ex.getClass().getSimpleName();
        List<String> addressLiterals = new ArrayList<>(baseAddressLiteralsToRedact.size() + 1);
        addressLiterals.addAll(baseAddressLiteralsToRedact);
        if (recipient != null && !recipient.isBlank()) {
            addressLiterals.add(recipient);
        }
        return EmailSender.sanitizeErrorMessage(
                ex.getMessage(),
                fallback,
                baseSecretsToRedact,
                addressLiterals
        );
    }

    private static String firstNonBlank(String... candidates) {
        for (String candidate : candidates) {
            if (candidate != null && !candidate.isBlank()) {
                return candidate.trim();
            }
        }
        return "";
    }
}
