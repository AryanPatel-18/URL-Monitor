package com.example.UrlMonitor.auth;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.mail.MailSendException;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;

import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class SmtpEmailVerificationSenderTests {

    @Test
    void sendsVerificationEmailWithEncodedTokenLinkAndFallbackFromAddress() {
        JavaMailSender mailSender = mock(JavaMailSender.class);
        SmtpEmailVerificationSender sender = new SmtpEmailVerificationSender(
                mailSender,
                "http://localhost:8080/",
                "",
                "sender@gmail.com");

        UUID userId = UUID.randomUUID();
        Instant expiresAt = Instant.parse("2026-12-03T12:00:00Z");

        sender.sendVerificationEmail(userId, "user@example.com", "tok+1/2=", expiresAt);

        ArgumentCaptor<SimpleMailMessage> captor = ArgumentCaptor.forClass(SimpleMailMessage.class);
        verify(mailSender).send(captor.capture());

        SimpleMailMessage msg = captor.getValue();
        assertEquals("sender@gmail.com", msg.getFrom());
        assertNotNull(msg.getTo());
        assertEquals("user@example.com", msg.getTo()[0]);
        assertEquals("Verify your Monitor URLs account", msg.getSubject());
        assertNotNull(msg.getText());
        assertTrue(msg.getText().contains("http://localhost:8080/api/v1/auth/verify-email?token=tok%2B1%2F2%3D"));
        assertTrue(msg.getText().contains(expiresAt.toString()));
    }

    @Test
    void throwsBadGatewayAuthExceptionWhenMailSendFails() {
        JavaMailSender mailSender = mock(JavaMailSender.class);
        doThrow(new MailSendException("SMTP auth failed"))
                .when(mailSender).send(any(SimpleMailMessage.class));

        SmtpEmailVerificationSender sender = new SmtpEmailVerificationSender(
                mailSender,
                "http://localhost:8080",
                "noreply@gmail.com",
                "sender@gmail.com");

        AuthException ex = assertThrows(AuthException.class, () ->
                sender.sendVerificationEmail(
                        UUID.randomUUID(),
                        "user@example.com",
                        "secret-token",
                        Instant.now()));

        assertEquals(HttpStatus.BAD_GATEWAY, ex.getStatus());
    }

    @Test
    void sanitizesRecipientEmailAndBearerSecretsOnFailureLog() {
        JavaMailSender mailSender = mock(JavaMailSender.class);
        doThrow(new MailSendException(
                "550 Rejected <User@Example.COM> from noreply@gmail.com via smtp-auth-user pass=smtp-app-password "
                        + "with token verify-tok-123 and link http://localhost:8080/api/v1/auth/verify-email?token=verify-tok-123 "
                        + "and secondary@other.org with Authorization: Bearer secret-jwt-token\nline2"))
                .when(mailSender).send(any(SimpleMailMessage.class));

        SmtpEmailVerificationSender sender = new SmtpEmailVerificationSender(
                mailSender,
                "http://localhost:8080",
                "noreply@gmail.com",
                "smtp-auth-user",
                "smtp-app-password");

        Logger logger = (Logger) LoggerFactory.getLogger(SmtpEmailVerificationSender.class);
        ListAppender<ILoggingEvent> listAppender = new ListAppender<>();
        listAppender.start();
        logger.addAppender(listAppender);

        UUID userId = UUID.randomUUID();
        try {
            AuthException ex = assertThrows(AuthException.class, () ->
                    sender.sendVerificationEmail(
                            userId,
                            "user@example.com",
                            "verify-tok-123",
                            Instant.now()));

            assertEquals(HttpStatus.BAD_GATEWAY, ex.getStatus());
            assertEquals(1, listAppender.list.size());

            ILoggingEvent event = listAppender.list.getFirst();
            assertEquals(Level.ERROR, event.getLevel());
            String formatted = event.getFormattedMessage();
            assertTrue(formatted.contains(userId.toString()));
            assertTrue(formatted.contains("[REDACTED]"));
            assertFalse(formatted.toLowerCase().contains("user@example.com"));
            assertFalse(formatted.toLowerCase().contains("secondary@other.org"));
            assertFalse(formatted.toLowerCase().contains("noreply@gmail.com"));
            assertFalse(formatted.toLowerCase().contains("smtp-auth-user"));
            assertFalse(formatted.contains("smtp-app-password"));
            assertFalse(formatted.contains("verify-tok-123"));
            assertFalse(formatted.contains("secret-jwt-token"));
            assertFalse(formatted.contains("\n"));
            assertFalse(formatted.contains("\r"));
        } finally {
            logger.detachAppender(listAppender);
            listAppender.stop();
        }
    }
}
