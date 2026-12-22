package com.example.UrlMonitor.notification;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Objects;

/**
 * PII-free fallback {@link EmailSender} active across all profiles (including {@code test})
 * whenever {@link SmtpEmailSender} or another {@link EmailSender} bean is not registered.
 */
public class LoggingEmailSender implements EmailSender {

    private static final Logger log = LoggerFactory.getLogger(LoggingEmailSender.class);

    @Override
    public EmailDeliveryResult send(NotificationContext context) {
        Objects.requireNonNull(context, "context must not be null");
        String target = EmailSender.sanitizeDisplayUrl(context.monitorUrl(), context.requestPath());
        log.info(
                "Notification email logged (fallback) eventId={} incidentId={} monitorRequestId={} userId={} type={} failureCount={} target={}",
                context.eventId(),
                context.incidentId(),
                context.monitorRequestId(),
                context.userId(),
                context.notificationType(),
                context.effectiveFailureCount(),
                target
        );
        return EmailDeliveryResult.success();
    }

    @Configuration
    static class FallbackConfiguration {
        @Bean
        @ConditionalOnMissingBean(EmailSender.class)
        LoggingEmailSender loggingEmailSender() {
            return new LoggingEmailSender();
        }
    }
}
