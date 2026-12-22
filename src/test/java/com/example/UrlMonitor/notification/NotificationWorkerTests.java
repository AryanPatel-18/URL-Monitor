package com.example.UrlMonitor.notification;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.example.UrlMonitor.common.ProcessRoleProperties;
import com.example.UrlMonitor.messaging.KafkaTopics;
import com.example.UrlMonitor.messaging.NotificationEvent;
import com.example.UrlMonitor.observability.NotificationMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.mail.Address;
import jakarta.mail.MessagingException;
import jakarta.mail.SendFailedException;
import jakarta.mail.internet.AddressException;
import jakarta.mail.internet.InternetAddress;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.slf4j.LoggerFactory;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.PreparedStatementSetter;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.SendResult;
import org.springframework.mail.MailAuthenticationException;
import org.springframework.mail.MailParseException;
import org.springframework.mail.MailPreparationException;
import org.springframework.mail.MailSendException;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.scheduling.annotation.ScheduledAnnotationBeanPostProcessor;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

import java.lang.reflect.Method;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class NotificationWorkerTests {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private static final class MutableClock extends Clock {
        private Instant current;

        private MutableClock(Instant initial) {
            this.current = initial;
        }

        void advanceMillis(long millis) {
            this.current = this.current.plusMillis(millis);
        }

        @Override
        public ZoneOffset getZone() {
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

    @SuppressWarnings("unchecked")
    private static KafkaTemplate<String, String> mockKafkaTemplate(
            List<ProducerRecord<String, String>> capturedRecords,
            String failingTopic) {
        KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        when(template.send(any(ProducerRecord.class))).thenAnswer(inv -> {
            ProducerRecord<String, String> rec = inv.getArgument(0);
            if (failingTopic != null && failingTopic.equals(rec.topic())) {
                return CompletableFuture.failedFuture(new RuntimeException("Simulated Kafka send failure"));
            }
            capturedRecords.add(rec);
            return CompletableFuture.completedFuture(new SendResult<>(
                    rec,
                    new RecordMetadata(new TopicPartition(rec.topic(), 0), 0L, 0, 0L, 0, 0)
            ));
        });
        return template;
    }

    private static String headerValue(ProducerRecord<String, String> record, String headerName) {
        var header = record.headers().lastHeader(headerName);
        return header != null ? new String(header.value(), StandardCharsets.UTF_8) : null;
    }

    private static NotificationEvent sampleEvent(String type, Integer failureCount) {
        return new NotificationEvent(
                UUID.randomUUID(),
                UUID.randomUUID(),
                UUID.randomUUID(),
                UUID.randomUUID(),
                type,
                Instant.parse("2026-12-06T01:00:00Z"),
                failureCount
        );
    }

    private static EmailSender.NotificationContext sampleContext(
            NotificationEvent event,
            boolean emailVerified,
            Instant resolvedAt,
            int incidentFailureCount) {
        return new EmailSender.NotificationContext(
                event.eventId(),
                event.incidentId(),
                event.monitorRequestId(),
                event.userId(),
                event.notificationType(),
                event.occurredAt(),
                event.failureCount() != null ? event.failureCount() : incidentFailureCount,
                "verified.user@example.com",
                emailVerified,
                "Core API",
                "https://api.example.com",
                "Health",
                "/health",
                "GET",
                event.occurredAt().minusSeconds(180),
                resolvedAt,
                incidentFailureCount
        );
    }

    private static Exception createSmtpAddressFailedException(String email, int code, String message)
            throws Exception {
        Class<?> clazz = Class.forName("org.eclipse.angus.mail.smtp.SMTPAddressFailedException");
        return (Exception) clazz
                .getConstructor(InternetAddress.class, String.class, int.class, String.class)
                .newInstance(new InternetAddress(email), "RCPT TO", code, message);
    }

    private static Exception createSmtpSendFailedException(int code, String message) throws Exception {
        Class<?> clazz = Class.forName("org.eclipse.angus.mail.smtp.SMTPSendFailedException");
        return (Exception) clazz
                .getConstructor(
                        String.class,
                        int.class,
                        String.class,
                        Exception.class,
                        Address[].class,
                        Address[].class,
                        Address[].class
                )
                .newInstance("DATA", code, message, null, null, null, null);
    }

    private static MessagingException createMailConnectException(String host, int port, int timeoutMs)
            throws Exception {
        Class<?> socketConnectClass = Class.forName("org.eclipse.angus.mail.util.SocketConnectException");
        Object socketConnectEx = socketConnectClass
                .getConstructor(String.class, Exception.class, String.class, int.class, int.class)
                .newInstance("Couldn't connect", new ConnectException("Connection refused"), host, port, timeoutMs);
        Class<?> mailConnectClass = Class.forName("org.eclipse.angus.mail.util.MailConnectException");
        return (MessagingException) mailConnectClass
                .getConstructor(socketConnectClass)
                .newInstance(socketConnectEx);
    }

    @Nested
    class NotificationPropertiesTests {

        @Test
        void defaultsMatchApprovedConfiguration() {
            NotificationProperties properties = new NotificationProperties();

            assertThat(properties.getKafkaConsumerGroup()).isEqualTo("notification-worker-group");
            assertThat(properties.getConcurrency()).isEqualTo(3);
            assertThat(properties.getMaxPollRecords()).isEqualTo(10);
            assertThat(properties.getRetryMaxPollRecords()).isEqualTo(1);
            assertThat(properties.getMaxPollIntervalMs()).isEqualTo(600_000);
            assertThat(properties.getRetryMaxAttempts()).isEqualTo(3);
            assertThat(properties.getRetryDelaysMs()).containsExactly(10_000L, 30_000L, 90_000L);
            assertThat(properties.getClaimLeaseSeconds()).isEqualTo(45L);
            assertThat(properties.getSendTimeoutMs()).isEqualTo(5000L);
            assertThat(properties.getFrom()).isEmpty();
            assertThat(properties.getRetentionDays()).isEqualTo(90);
            assertThat(properties.getRetentionCleanupIntervalMs()).isEqualTo(3_600_000L);
            assertThat(properties.getRetentionInitialDelayMs()).isEqualTo(60_000L);
            assertThat(properties.getRetentionDeleteBatchSize()).isEqualTo(1000);
        }

        @Test
        void rejectsInvalidValuesAndDefensivelyCopiesRetryDelays() {
            NotificationProperties properties = new NotificationProperties();

            assertThatThrownBy(() -> properties.setKafkaConsumerGroup(null))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> properties.setKafkaConsumerGroup("   "))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> properties.setConcurrency(0))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> properties.setMaxPollRecords(0))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> properties.setRetryMaxPollRecords(0))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> properties.setMaxPollIntervalMs(999))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> properties.setRetryMaxAttempts(-1))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> properties.setRetryDelaysMs(null))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> properties.setRetryDelaysMs(List.of()))
                    .isInstanceOf(IllegalArgumentException.class);
            List<Long> withNull = new ArrayList<>();
            withNull.add(1000L);
            withNull.add(null);
            assertThatThrownBy(() -> properties.setRetryDelaysMs(withNull))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> properties.setRetryDelaysMs(List.of(1000L, -1L)))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> properties.setClaimLeaseSeconds(0L))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> properties.setSendTimeoutMs(0L))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> properties.setRetentionDays(0))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> properties.setRetentionCleanupIntervalMs(0L))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> properties.setRetentionInitialDelayMs(-1L))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> properties.setRetentionDeleteBatchSize(0))
                    .isInstanceOf(IllegalArgumentException.class);

            properties.setRetentionDays(30);
            properties.setRetentionCleanupIntervalMs(120_000L);
            properties.setRetentionInitialDelayMs(0L);
            properties.setRetentionDeleteBatchSize(250);
            assertThat(properties.getRetentionDays()).isEqualTo(30);
            assertThat(properties.getRetentionCleanupIntervalMs()).isEqualTo(120_000L);
            assertThat(properties.getRetentionInitialDelayMs()).isEqualTo(0L);
            assertThat(properties.getRetentionDeleteBatchSize()).isEqualTo(250);

            properties.setKafkaConsumerGroup("  custom-group  ");
            properties.setFrom("  alerts@example.com  ");
            List<Long> mutableDelays = new ArrayList<>(List.of(1000L, 2000L));
            properties.setRetryDelaysMs(mutableDelays);
            mutableDelays.add(3000L);

            assertThat(properties.getKafkaConsumerGroup()).isEqualTo("custom-group");
            assertThat(properties.getFrom()).isEqualTo("alerts@example.com");
            assertThat(properties.getRetryDelaysMs()).containsExactly(1000L, 2000L);
            assertThatThrownBy(() -> properties.getRetryDelaysMs().add(4000L))
                    .isInstanceOf(UnsupportedOperationException.class);

            properties.setFrom(null);
            assertThat(properties.getFrom()).isEmpty();
        }
    }

    @Nested
    class NotificationMailExceptionClassifierTests {

        @Test
        void mailSendExceptionWithNullCauseWrapping550SmtpAddressFailedIsPermanent() throws Exception {
            Exception smtp550 = createSmtpAddressFailedException(
                    "bad@example.com",
                    550,
                    "550 5.1.1 User unknown"
            );
            MailSendException ex = new MailSendException(Map.of("msg", smtp550));
            assertThat(ex.getCause()).isNull();

            NotificationMailExceptionClassifier.Classification result =
                    NotificationMailExceptionClassifier.classify(ex);

            assertThat(result.kind()).isEqualTo(NotificationMailExceptionClassifier.FailureKind.PERMANENT);
            assertThat(result.reasonCode()).isEqualTo("smtp_5xx");
        }

        @Test
        void mailSendExceptionWithNullCauseWrapping451SmtpSendFailedIsTransient() throws Exception {
            Exception smtp451 = createSmtpSendFailedException(
                    451,
                    "451 4.3.0 Temporary server error"
            );
            MailSendException ex = new MailSendException(Map.of("msg", smtp451));
            assertThat(ex.getCause()).isNull();

            NotificationMailExceptionClassifier.Classification result =
                    NotificationMailExceptionClassifier.classify(ex);

            assertThat(result.kind()).isEqualTo(NotificationMailExceptionClassifier.FailureKind.TRANSIENT);
            assertThat(result.reasonCode()).isEqualTo("smtp_4xx");
        }

        @Test
        void messagingExceptionNextExceptionWrappingSocketTimeoutIsTransient() {
            MessagingException outer = new MessagingException("Transport failed");
            outer.setNextException(new SocketTimeoutException("Read timed out"));

            NotificationMailExceptionClassifier.Classification result =
                    NotificationMailExceptionClassifier.classify(outer);

            assertThat(result.kind()).isEqualTo(NotificationMailExceptionClassifier.FailureKind.TRANSIENT);
            assertThat(result.reasonCode()).isEqualTo("mail_timeout");
        }

        @Test
        void mailAuthenticationExceptionDistinguishes535PermanentFrom421And454Transient() {
            NotificationMailExceptionClassifier.Classification auth535 =
                    NotificationMailExceptionClassifier.classify(
                            new MailAuthenticationException("535 5.7.8 Username and Password not accepted"));
            NotificationMailExceptionClassifier.Classification auth421 =
                    NotificationMailExceptionClassifier.classify(
                            new MailAuthenticationException("421 4.7.0 Try again later"));
            NotificationMailExceptionClassifier.Classification auth454 =
                    NotificationMailExceptionClassifier.classify(
                            new MailAuthenticationException("454 4.7.0 Temporary authentication failure"));

            assertThat(auth535.kind()).isEqualTo(NotificationMailExceptionClassifier.FailureKind.PERMANENT);
            assertThat(auth535.reasonCode()).isEqualTo("mail_auth_failed");

            assertThat(auth421.kind()).isEqualTo(NotificationMailExceptionClassifier.FailureKind.TRANSIENT);
            assertThat(auth421.reasonCode()).isEqualTo("mail_transient_auth");

            assertThat(auth454.kind()).isEqualTo(NotificationMailExceptionClassifier.FailureKind.TRANSIENT);
            assertThat(auth454.reasonCode()).isEqualTo("mail_transient_auth");
        }

        @Test
        void parsePreparationAddressAndIllegalArgumentArePermanent() {
            assertThat(NotificationMailExceptionClassifier.classify(new AddressException("Bad address")).kind())
                    .isEqualTo(NotificationMailExceptionClassifier.FailureKind.PERMANENT);
            assertThat(NotificationMailExceptionClassifier.classify(new MailParseException("Bad syntax")).kind())
                    .isEqualTo(NotificationMailExceptionClassifier.FailureKind.PERMANENT);
            assertThat(NotificationMailExceptionClassifier.classify(new MailPreparationException("Bad mime")).kind())
                    .isEqualTo(NotificationMailExceptionClassifier.FailureKind.PERMANENT);

            NotificationMailExceptionClassifier.Classification illegalArg =
                    NotificationMailExceptionClassifier.classify(new IllegalArgumentException("Null recipient"));
            assertThat(illegalArg.kind()).isEqualTo(NotificationMailExceptionClassifier.FailureKind.PERMANENT);
            assertThat(illegalArg.reasonCode()).isEqualTo("mail_invalid_argument");
        }

        @Test
        void mailConnectExceptionIsTransient() throws Exception {
            MessagingException ex = createMailConnectException("smtp.gmail.com", 587, 5000);

            NotificationMailExceptionClassifier.Classification result =
                    NotificationMailExceptionClassifier.classify(ex);

            assertThat(result.kind()).isEqualTo(NotificationMailExceptionClassifier.FailureKind.TRANSIENT);
            assertThat(result.reasonCode()).isEqualTo("mail_connect_error");
        }

        @Test
        void sendFailedExceptionWithInvalidOnlyAddressesIsPermanent() throws Exception {
            SendFailedException ex = new SendFailedException(
                    "Invalid Addresses",
                    null,
                    null,
                    null,
                    new Address[]{new InternetAddress("invalid@example.com")}
            );

            NotificationMailExceptionClassifier.Classification result =
                    NotificationMailExceptionClassifier.classify(ex);

            assertThat(result.kind()).isEqualTo(NotificationMailExceptionClassifier.FailureKind.PERMANENT);
            assertThat(result.reasonCode()).isEqualTo("invalid_recipient");
        }

        @Test
        void cycleSafeTraversalHandlesSelfReferencingCausesAndNextExceptions() {
            MessagingException first = new MessagingException("First");
            MessagingException second = new MessagingException("Second", first);
            first.setNextException(second);

            NotificationMailExceptionClassifier.Classification result =
                    NotificationMailExceptionClassifier.classify(first);

            assertThat(result.kind()).isEqualTo(NotificationMailExceptionClassifier.FailureKind.TRANSIENT);
            assertThat(result.reasonCode()).isEqualTo("mail_transient_error");
        }
    }

    @Nested
    class SmtpAndLoggingEmailSenderTests {

        private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
                .withUserConfiguration(
                        NotificationConfig.class,
                        SmtpEmailSender.class,
                        LoggingEmailSender.FallbackConfiguration.class
                )
                .withBean(JavaMailSender.class, () -> mock(JavaMailSender.class));

        @Test
        void smtpSenderFormatsIncidentOpenedSanitizingCrlfQueryUserinfoAndNullFailureCount() {
            JavaMailSender mailSender = mock(JavaMailSender.class);
            NotificationProperties properties = new NotificationProperties();
            SmtpEmailSender sender = new SmtpEmailSender(
                    mailSender,
                    properties,
                    "noreply@monitor.example",
                    "smtp-user@monitor.example",
                    "super-secret-pass"
            );

            Instant occurredAt = Instant.parse("2026-12-06T01:00:00Z");
            EmailSender.NotificationContext context = new EmailSender.NotificationContext(
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    NotificationLog.TYPE_INCIDENT_OPENED,
                    occurredAt,
                    null,
                    "alert-recipient@example.com",
                    true,
                    "Prod\r\nBcc: attacker@evil.com",
                    "https://user:secretpass@api.example.com:8443/v1?apiKey=topsecret#frag",
                    "Health\nCheck\0",
                    "/health?token=secret123#top",
                    "GET\r\n",
                    occurredAt.minusSeconds(120),
                    null,
                    4
            );

            EmailSender.EmailDeliveryResult result = sender.send(context);

            assertThat(result.sent()).isTrue();
            assertThat(result.retryable()).isFalse();

            ArgumentCaptor<SimpleMailMessage> captor = ArgumentCaptor.forClass(SimpleMailMessage.class);
            verify(mailSender).send(captor.capture());

            SimpleMailMessage message = captor.getValue();
            assertThat(message.getFrom()).isEqualTo("noreply@monitor.example");
            assertThat(message.getTo()).containsExactly("alert-recipient@example.com");
            assertThat(message.getSubject())
                    .doesNotContain("\r", "\n", "\0")
                    .contains("[ALERT] Monitor Down:")
                    .hasSizeLessThanOrEqualTo(EmailSender.MAX_SUBJECT_LENGTH);
            assertThat(message.getText())
                    .contains("https://api.example.com:8443/v1/health")
                    .doesNotContain("secretpass", "apiKey=", "token=secret123", "#frag", "#top", "\0")
                    .contains("Failure Count: 4")
                    .contains("2026-12-06T01:00:00Z");
        }

        @Test
        void smtpSenderFormatsIncidentResolvedWithOutageDurationAndNullResolvedAtFallback() {
            JavaMailSender mailSender = mock(JavaMailSender.class);
            NotificationProperties properties = new NotificationProperties();
            properties.setFrom("alerts@monitor.example");
            SmtpEmailSender sender = new SmtpEmailSender(
                    mailSender,
                    properties,
                    "",
                    "smtp-user@monitor.example",
                    "super-secret-pass"
            );

            Instant startedAt = Instant.parse("2026-12-06T01:00:00Z");
            Instant resolvedAt = Instant.parse("2026-12-06T01:05:30Z");

            EmailSender.NotificationContext explicitResolved = new EmailSender.NotificationContext(
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    NotificationLog.TYPE_INCIDENT_RESOLVED,
                    resolvedAt,
                    3,
                    "alert-recipient@example.com",
                    true,
                    "Billing API",
                    "https://billing.example.com",
                    "Status",
                    "/status",
                    "GET",
                    startedAt,
                    resolvedAt,
                    3
            );

            EmailSender.NotificationContext nullResolvedAt = new EmailSender.NotificationContext(
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    NotificationLog.TYPE_INCIDENT_RESOLVED,
                    resolvedAt,
                    null,
                    "alert-recipient@example.com",
                    true,
                    "Billing API",
                    "https://billing.example.com",
                    "Status",
                    "/status",
                    "GET",
                    startedAt,
                    null,
                    5
            );

            assertThat(sender.send(explicitResolved).sent()).isTrue();
            assertThat(sender.send(nullResolvedAt).sent()).isTrue();

            ArgumentCaptor<SimpleMailMessage> captor = ArgumentCaptor.forClass(SimpleMailMessage.class);
            verify(mailSender, times(2)).send(captor.capture());

            List<SimpleMailMessage> sentMessages = captor.getAllValues();
            assertThat(sentMessages.get(0).getSubject()).startsWith("[RESOLVED] Monitor Recovered:");
            assertThat(sentMessages.get(0).getText()).contains("Outage Duration: 5m 30s");
            assertThat(sentMessages.get(1).getText())
                    .contains("Outage Duration: 5m 30s")
                    .contains("Failure Count: 5");
        }

        @Test
        void smtpSenderRedactsPasswordRecipientAndNulCharsOnFailures() throws Exception {
            JavaMailSender mailSender = mock(JavaMailSender.class);
            NotificationProperties properties = new NotificationProperties();
            SmtpEmailSender sender = new SmtpEmailSender(
                    mailSender,
                    properties,
                    "",
                    "smtp-user@monitor.example",
                    "mail-secret-password"
            );

            EmailSender.NotificationContext context = new EmailSender.NotificationContext(
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    NotificationLog.TYPE_INCIDENT_OPENED,
                    Instant.parse("2026-12-06T01:00:00Z"),
                    2,
                    "victim.user@example.com",
                    true,
                    "API",
                    "https://api.example.com",
                    "Health",
                    "/health",
                    "GET",
                    Instant.parse("2026-12-06T00:59:00Z"),
                    null,
                    2
            );

            Exception transientSmtp = createSmtpSendFailedException(451, "451 temp error");
            doThrow(new MailSendException(
                    "SMTP 451 for victim.user@example.com using mail-secret-password\0",
                    null,
                    Map.of("msg", transientSmtp)
            )).when(mailSender).send(any(SimpleMailMessage.class));

            EmailSender.EmailDeliveryResult transientResult = sender.send(context);
            assertThat(transientResult.sent()).isFalse();
            assertThat(transientResult.retryable()).isTrue();
            assertThat(transientResult.reasonCode()).isEqualTo("smtp_4xx");
            assertThat(transientResult.errorMessage())
                    .contains("[REDACTED]")
                    .doesNotContain("victim.user@example.com", "mail-secret-password", "\0");

            Exception permanentSmtp = createSmtpAddressFailedException(
                    "victim.user@example.com",
                    550,
                    "550 rejected"
            );
            doThrow(new MailSendException(
                    "Rejected victim.user@example.com auth mail-secret-password",
                    null,
                    Map.of("msg", permanentSmtp)
            )).when(mailSender).send(any(SimpleMailMessage.class));

            EmailSender.EmailDeliveryResult permanentResult = sender.send(context);
            assertThat(permanentResult.sent()).isFalse();
            assertThat(permanentResult.retryable()).isFalse();
            assertThat(permanentResult.reasonCode()).isEqualTo("smtp_5xx");
            assertThat(permanentResult.errorMessage())
                    .contains("[REDACTED]")
                    .doesNotContain("victim.user@example.com", "mail-secret-password", "\0");
        }

        @Test
        void loggingEmailSenderReturnsSentTrueWithoutLoggingEmailPii() {
            Logger logger = (Logger) LoggerFactory.getLogger(LoggingEmailSender.class);
            ListAppender<ILoggingEvent> appender = new ListAppender<>();
            appender.start();
            logger.addAppender(appender);

            try {
                LoggingEmailSender sender = new LoggingEmailSender();
                UUID eventId = UUID.randomUUID();
                UUID incidentId = UUID.randomUUID();
                UUID requestId = UUID.randomUUID();
                UUID userId = UUID.randomUUID();

                EmailSender.NotificationContext context = new EmailSender.NotificationContext(
                        eventId,
                        incidentId,
                        requestId,
                        userId,
                        NotificationLog.TYPE_INCIDENT_OPENED,
                        Instant.parse("2026-12-06T01:00:00Z"),
                        null,
                        "pii.recipient@example.com",
                        true,
                        "Core API",
                        "https://user:pass@api.example.com/v1?secret=1#frag",
                        "Ping",
                        "/ping?key=hidden",
                        "GET",
                        Instant.parse("2026-12-06T00:58:00Z"),
                        null,
                        3
                );

                EmailSender.EmailDeliveryResult result = sender.send(context);

                assertThat(result.sent()).isTrue();
                assertThat(result.retryable()).isFalse();
                assertThat(appender.list).hasSize(1);
                String formattedLog = appender.list.get(0).getFormattedMessage();
                assertThat(formattedLog)
                        .contains(eventId.toString(), incidentId.toString(), requestId.toString(), userId.toString())
                        .contains("https://api.example.com/v1/ping")
                        .doesNotContain("pii.recipient@example.com", "user:pass", "secret=1", "key=hidden", "#frag");
            } finally {
                logger.detachAppender(appender);
            }
        }

        @Test
        void applicationContextRunnerActivatesSmtpOnlyUnderNonTestWithNonBlankMailCredentials() {
            contextRunner
                    .withPropertyValues(
                            "spring.profiles.active=test",
                            "spring.mail.host=smtp.gmail.com",
                            "spring.mail.username=alerts@example.com",
                            "spring.mail.password=secret"
                    )
                    .run(ctx -> {
                        assertThat(ctx).hasSingleBean(EmailSender.class);
                        assertThat(ctx).hasSingleBean(LoggingEmailSender.class);
                        assertThat(ctx).doesNotHaveBean(SmtpEmailSender.class);
                        assertThat(ctx).hasSingleBean(NotificationProperties.class);
                    });

            contextRunner
                    .withPropertyValues(
                            "spring.profiles.active=prod",
                            "spring.mail.host=smtp.gmail.com",
                            "spring.mail.username=alerts@example.com",
                            "spring.mail.password=secret"
                    )
                    .run(ctx -> {
                        assertThat(ctx).hasSingleBean(EmailSender.class);
                        assertThat(ctx).hasSingleBean(SmtpEmailSender.class);
                        assertThat(ctx).doesNotHaveBean(LoggingEmailSender.class);
                    });

            contextRunner
                    .withPropertyValues(
                            "spring.profiles.active=prod",
                            "spring.mail.host=smtp.gmail.com",
                            "spring.mail.username=alerts@example.com",
                            "spring.mail.password="
                    )
                    .run(ctx -> {
                        assertThat(ctx).hasSingleBean(EmailSender.class);
                        assertThat(ctx).hasSingleBean(LoggingEmailSender.class);
                        assertThat(ctx).doesNotHaveBean(SmtpEmailSender.class);
                    });

            contextRunner
                    .withPropertyValues(
                            "spring.profiles.active=prod",
                            "spring.mail.host=",
                            "spring.mail.username=alerts@example.com",
                            "spring.mail.password=secret"
                    )
                    .run(ctx -> {
                        assertThat(ctx).hasSingleBean(EmailSender.class);
                        assertThat(ctx).hasSingleBean(LoggingEmailSender.class);
                        assertThat(ctx).doesNotHaveBean(SmtpEmailSender.class);
                    });

            contextRunner
                    .withPropertyValues(
                            "spring.profiles.active=prod",
                            "spring.mail.host=smtp.gmail.com",
                            "spring.mail.username=alerts@example.com",
                            "spring.mail.password=p'ass'word"
                    )
                    .run(ctx -> {
                        assertThat(ctx).hasNotFailed();
                        assertThat(ctx).hasSingleBean(EmailSender.class);
                        assertThat(ctx).hasSingleBean(SmtpEmailSender.class);
                        assertThat(ctx).doesNotHaveBean(LoggingEmailSender.class);
                    });
        }

        @Test
        void smtpSenderAndNotificationServiceRedactCaseAlteredEmailsAndBounceAddresses() throws Exception {
            JavaMailSender mailSender = mock(JavaMailSender.class);
            NotificationProperties properties = new NotificationProperties();
            properties.setFrom("NoReply@Monitor.Example");
            SmtpEmailSender sender = new SmtpEmailSender(
                    mailSender,
                    properties,
                    "",
                    "Smtp-User@Monitor.Example",
                    "p'ass#secret"
            );

            EmailSender.NotificationContext context = new EmailSender.NotificationContext(
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    NotificationLog.TYPE_INCIDENT_OPENED,
                    Instant.parse("2026-12-06T01:00:00Z"),
                    1,
                    "alice@example.com",
                    true,
                    "API",
                    "https://api.example.com",
                    "Health",
                    "/health",
                    "GET",
                    Instant.parse("2026-12-06T00:59:00Z"),
                    null,
                    1
            );

            Exception permanentSmtp = createSmtpAddressFailedException(
                    "alice@example.com",
                    550,
                    "550 bounce"
            );
            doThrow(new MailSendException(
                    "550 <Alice@Example.COM> rejected by <mailer-daemon@mx.google.com> from noreply@monitor.example via smtp-user@monitor.example pass p'ass#secret",
                    null,
                    Map.of("msg", permanentSmtp)
            )).when(mailSender).send(any(SimpleMailMessage.class));

            EmailSender.EmailDeliveryResult result = sender.send(context);
            assertThat(result.sent()).isFalse();
            assertThat(result.errorMessage())
                    .contains("[REDACTED]")
                    .doesNotContainIgnoringCase("alice@example.com")
                    .doesNotContainIgnoringCase("noreply@monitor.example")
                    .doesNotContainIgnoringCase("smtp-user@monitor.example")
                    .doesNotContainIgnoringCase("mailer-daemon@mx.google.com")
                    .doesNotContain("p'ass#secret");

            String serviceSanitized = NotificationService.sanitizeError(
                    "421 <Alice@Example.COM> bounce to forwarding.target+alerts@sub.domain.org",
                    "alice@example.com"
            );
            assertThat(serviceSanitized)
                    .isEqualTo("421 <[REDACTED]> bounce to [REDACTED]");
        }

        @Test
        void sanitizeDisplayUrlPreservesPercentEncodingAndStripsMultiAtAndSpaceUserinfoInFallback() {
            assertThat(EmailSender.sanitizeDisplayUrl(
                    "https://user:secret@api.example.com:8443/v1%20api?token=abc#frag",
                    "/items%2F1?debug=true#top"
            )).isEqualTo("https://api.example.com:8443/v1%20api/items%2F1");

            assertThat(EmailSender.sanitizeDisplayUrl(
                    "https://user:p@ss@api.example.com/bad path?secret=1#frag",
                    "/check%20now"
            )).isEqualTo("https://api.example.com/bad path/check%20now");

            assertThat(EmailSender.sanitizeDisplayUrl(
                    "https://user:my pass@api.example.com/bad path",
                    null
            )).isEqualTo("https://api.example.com/bad path");

            assertThat(EmailSender.sanitizeDisplayUrl(
                    "https://api.example.com?email=a@b.com bad",
                    "/status"
            )).isEqualTo("https://api.example.com/status");
        }
    }

    @Nested
    class NotificationLogStoreTests {

        private TransactionTemplate recordingTxTemplate(PlatformTransactionManager txManager) {
            when(txManager.getTransaction(any())).thenAnswer(inv -> new SimpleTransactionStatus());
            return new TransactionTemplate(txManager);
        }

        private ResultSet mockClaimRow(UUID logId, int attemptCount) throws SQLException {
            ResultSet rs = mock(ResultSet.class);
            when(rs.getObject("id", UUID.class)).thenReturn(logId);
            when(rs.getInt("attempt_count")).thenReturn(attemptCount);
            return rs;
        }

        private ResultSet mockEventIdRow(UUID id, UUID incidentId, String type, String status) throws SQLException {
            ResultSet rs = mock(ResultSet.class);
            when(rs.getObject("id", UUID.class)).thenReturn(id);
            when(rs.getObject("incident_id", UUID.class)).thenReturn(incidentId);
            when(rs.getString("notification_type")).thenReturn(type);
            when(rs.getString("delivery_status")).thenReturn(status);
            return rs;
        }

        @Test
        @SuppressWarnings("unchecked")
        void loadContextMapsFourTableJoinWithNullFailureCountFallbackAndEmptyWhenMissing() throws Exception {
            JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
            MutableClock clock = new MutableClock(Instant.parse("2026-12-06T01:00:00Z"));
            NotificationLogStore store = new NotificationLogStore(jdbcTemplate, null, clock);

            NotificationEvent event = sampleEvent(NotificationLog.TYPE_INCIDENT_OPENED, null);
            UUID dbReqId = UUID.randomUUID();
            UUID dbUserId = UUID.randomUUID();
            Instant startedAt = Instant.parse("2026-12-06T00:55:00Z");

            ResultSet rs = mock(ResultSet.class);
            when(rs.getString("email")).thenReturn("owner@example.com");
            when(rs.getBoolean("email_verified")).thenReturn(true);
            when(rs.getObject("owner_user_id", UUID.class)).thenReturn(dbUserId);
            when(rs.getString("monitor_name")).thenReturn("Payments");
            when(rs.getString("monitor_url")).thenReturn("https://pay.example.com");
            when(rs.getObject("monitor_request_id", UUID.class)).thenReturn(dbReqId);
            when(rs.getString("request_name")).thenReturn("Health");
            when(rs.getString("request_path")).thenReturn("/health");
            when(rs.getString("request_method")).thenReturn("GET");
            when(rs.getObject("started_at", OffsetDateTime.class))
                    .thenReturn(OffsetDateTime.ofInstant(startedAt, ZoneOffset.UTC));
            when(rs.getObject("resolved_at", OffsetDateTime.class)).thenReturn(null);
            when(rs.getTimestamp("resolved_at")).thenReturn(null);
            when(rs.getInt("failure_count")).thenReturn(6);

            when(jdbcTemplate.query(
                    eq(NotificationLogStore.LOAD_CONTEXT_SQL),
                    any(RowMapper.class),
                    eq(event.incidentId())
            )).thenAnswer(inv -> {
                RowMapper<EmailSender.NotificationContext> mapper = inv.getArgument(1);
                return List.of(mapper.mapRow(rs, 0));
            });

            Optional<EmailSender.NotificationContext> ctxOpt = store.loadContext(event);
            assertThat(ctxOpt).isPresent();
            EmailSender.NotificationContext ctx = ctxOpt.get();
            assertThat(ctx.monitorRequestId()).isEqualTo(dbReqId);
            assertThat(ctx.userId()).isEqualTo(dbUserId);
            assertThat(ctx.recipientEmail()).isEqualTo("owner@example.com");
            assertThat(ctx.emailVerified()).isTrue();
            assertThat(ctx.failureCount()).isEqualTo(6);
            assertThat(ctx.effectiveFailureCount()).isEqualTo(6);
            assertThat(ctx.incidentStartedAt()).isEqualTo(startedAt);
            assertThat(ctx.incidentResolvedAt()).isNull();

            // Missing incident/entity returns empty
            NotificationEvent missingEvent = sampleEvent(NotificationLog.TYPE_INCIDENT_OPENED, 3);
            when(jdbcTemplate.query(
                    eq(NotificationLogStore.LOAD_CONTEXT_SQL),
                    any(RowMapper.class),
                    eq(missingEvent.incidentId())
            )).thenReturn(List.of());

            assertThat(store.loadContext(missingEvent)).isEmpty();
        }

        @Test
        @SuppressWarnings("unchecked")
        void claimForDeliveryHandlesInsertWinReclaimActiveLeaseReadCommittedRaceTerminalConflictAndFk23503()
                throws Exception {
            JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
            PlatformTransactionManager txManager = mock(PlatformTransactionManager.class);
            TransactionTemplate txTemplate = recordingTxTemplate(txManager);
            MutableClock clock = new MutableClock(Instant.parse("2026-12-06T01:00:00Z"));
            NotificationLogStore store = new NotificationLogStore(jdbcTemplate, txTemplate, clock);

            // 1. Step 1 INSERT ... ON CONFLICT DO NOTHING RETURNING wins
            NotificationEvent ev1 = sampleEvent(NotificationLog.TYPE_INCIDENT_OPENED, 3);
            UUID logId1 = UUID.randomUUID();
            when(jdbcTemplate.query(
                    eq(NotificationLogStore.INSERT_CLAIM_SQL),
                    any(RowMapper.class),
                    any(UUID.class),
                    eq(ev1.eventId()),
                    eq(ev1.incidentId()),
                    eq(ev1.userId()),
                    eq(ev1.notificationType()),
                    eq(45L)
            )).thenAnswer(inv -> List.of(((RowMapper<?>) inv.getArgument(1)).mapRow(mockClaimRow(logId1, 1), 0)));

            NotificationLogStore.ClaimResult win = store.claimForDelivery(ev1, 45L);
            assertThat(win.status()).isEqualTo(NotificationLogStore.ClaimStatus.CLAIMED);
            assertThat(win.logId()).isEqualTo(logId1);
            assertThat(win.attemptCount()).isEqualTo(1);
            verify(txManager, times(1)).commit(any(TransactionStatus.class));

            // 2. Step 3 reclaim (FAILED_RETRYABLE or expired PENDING lease)
            NotificationEvent ev2 = sampleEvent(NotificationLog.TYPE_INCIDENT_OPENED, 3);
            UUID logId2 = UUID.randomUUID();
            when(jdbcTemplate.query(
                    eq(NotificationLogStore.INSERT_CLAIM_SQL),
                    any(RowMapper.class),
                    any(UUID.class),
                    eq(ev2.eventId()),
                    eq(ev2.incidentId()),
                    eq(ev2.userId()),
                    eq(ev2.notificationType()),
                    eq(45L)
            )).thenReturn(List.of());
            when(jdbcTemplate.query(
                    eq(NotificationLogStore.FIND_BY_EVENT_ID_SQL),
                    any(RowMapper.class),
                    eq(ev2.eventId())
            )).thenReturn(List.of());
            when(jdbcTemplate.query(
                    eq(NotificationLogStore.RECLAIM_FOR_DELIVERY_SQL),
                    any(RowMapper.class),
                    eq(45L),
                    eq(ev2.incidentId()),
                    eq(ev2.notificationType())
            )).thenAnswer(inv -> List.of(((RowMapper<?>) inv.getArgument(1)).mapRow(mockClaimRow(logId2, 2), 0)));

            NotificationLogStore.ClaimResult reclaimed = store.claimForDelivery(ev2, 45L);
            assertThat(reclaimed.status()).isEqualTo(NotificationLogStore.ClaimStatus.CLAIMED);
            assertThat(reclaimed.logId()).isEqualTo(logId2);
            assertThat(reclaimed.attemptCount()).isEqualTo(2);

            // 3. Step 4 active PENDING lease & concurrent READ COMMITTED FAILED_RETRYABLE observation -> ACTIVE_LEASE_IN_FLIGHT
            NotificationEvent ev3 = sampleEvent(NotificationLog.TYPE_INCIDENT_RESOLVED, 3);
            when(jdbcTemplate.query(
                    eq(NotificationLogStore.INSERT_CLAIM_SQL),
                    any(RowMapper.class),
                    any(UUID.class),
                    eq(ev3.eventId()),
                    eq(ev3.incidentId()),
                    eq(ev3.userId()),
                    eq(ev3.notificationType()),
                    eq(45L)
            )).thenReturn(List.of());
            when(jdbcTemplate.query(
                    eq(NotificationLogStore.FIND_BY_EVENT_ID_SQL),
                    any(RowMapper.class),
                    eq(ev3.eventId())
            )).thenReturn(List.of());
            when(jdbcTemplate.query(
                    eq(NotificationLogStore.RECLAIM_FOR_DELIVERY_SQL),
                    any(RowMapper.class),
                    eq(45L),
                    eq(ev3.incidentId()),
                    eq(ev3.notificationType())
            )).thenReturn(List.of());

            ResultSet pendingRs = mock(ResultSet.class);
            when(pendingRs.getString("delivery_status")).thenReturn(NotificationLog.STATUS_PENDING);
            when(jdbcTemplate.query(
                    eq(NotificationLogStore.FIND_DELIVERY_STATUS_SQL),
                    any(RowMapper.class),
                    eq(ev3.incidentId()),
                    eq(ev3.notificationType())
            )).thenAnswer(inv -> List.of(((RowMapper<?>) inv.getArgument(1)).mapRow(pendingRs, 0)));
            assertThat(store.claimForDelivery(ev3, 45L).status())
                    .isEqualTo(NotificationLogStore.ClaimStatus.ACTIVE_LEASE_IN_FLIGHT);

            // Concurrent READ COMMITTED worker transitioned PENDING -> FAILED_RETRYABLE between Step 3 and Step 4
            ResultSet retryableRs = mock(ResultSet.class);
            when(retryableRs.getString("delivery_status")).thenReturn(NotificationLog.STATUS_FAILED_RETRYABLE);
            when(jdbcTemplate.query(
                    eq(NotificationLogStore.FIND_DELIVERY_STATUS_SQL),
                    any(RowMapper.class),
                    eq(ev3.incidentId()),
                    eq(ev3.notificationType())
            )).thenAnswer(inv -> List.of(((RowMapper<?>) inv.getArgument(1)).mapRow(retryableRs, 0)));
            assertThat(store.claimForDelivery(ev3, 45L).status())
                    .isEqualTo(NotificationLogStore.ClaimStatus.ACTIVE_LEASE_IN_FLIGHT);

            // 4. Terminal SENT / DEAD_LETTER / SKIPPED -> ALREADY_TERMINAL
            for (String terminal : List.of(
                    NotificationLog.STATUS_SENT,
                    NotificationLog.STATUS_DEAD_LETTER,
                    NotificationLog.STATUS_SKIPPED)) {
                ResultSet terminalRs = mock(ResultSet.class);
                when(terminalRs.getString("delivery_status")).thenReturn(terminal);
                when(jdbcTemplate.query(
                        eq(NotificationLogStore.FIND_DELIVERY_STATUS_SQL),
                        any(RowMapper.class),
                        eq(ev3.incidentId()),
                        eq(ev3.notificationType())
                )).thenAnswer(inv -> List.of(((RowMapper<?>) inv.getArgument(1)).mapRow(terminalRs, 0)));

                NotificationLogStore.ClaimResult termResult = store.claimForDelivery(ev3, 45L);
                assertThat(termResult.status()).isEqualTo(NotificationLogStore.ClaimStatus.ALREADY_TERMINAL);
                assertThat(termResult.terminalStatus()).isEqualTo(terminal);
            }

            // Step 4 empty -> DELETED_ENTITY
            when(jdbcTemplate.query(
                    eq(NotificationLogStore.FIND_DELIVERY_STATUS_SQL),
                    any(RowMapper.class),
                    eq(ev3.incidentId()),
                    eq(ev3.notificationType())
            )).thenReturn(List.of());
            assertThat(store.claimForDelivery(ev3, 45L).status())
                    .isEqualTo(NotificationLogStore.ClaimStatus.DELETED_ENTITY);

            // 5. Step 2 event_id mismatch -> CONFLICTING_EVENT_ID
            NotificationEvent ev4 = sampleEvent(NotificationLog.TYPE_INCIDENT_OPENED, 2);
            when(jdbcTemplate.query(
                    eq(NotificationLogStore.INSERT_CLAIM_SQL),
                    any(RowMapper.class),
                    any(UUID.class),
                    eq(ev4.eventId()),
                    eq(ev4.incidentId()),
                    eq(ev4.userId()),
                    eq(ev4.notificationType()),
                    eq(45L)
            )).thenReturn(List.of());
            ResultSet conflictRs = mockEventIdRow(
                    UUID.randomUUID(), UUID.randomUUID(), NotificationLog.TYPE_INCIDENT_OPENED, NotificationLog.STATUS_SENT);
            when(jdbcTemplate.query(
                    eq(NotificationLogStore.FIND_BY_EVENT_ID_SQL),
                    any(RowMapper.class),
                    eq(ev4.eventId())
            )).thenAnswer(inv -> List.of(((RowMapper<?>) inv.getArgument(1)).mapRow(conflictRs, 0)));
            assertThat(store.claimForDelivery(ev4, 45L).status())
                    .isEqualTo(NotificationLogStore.ClaimStatus.CONFLICTING_EVENT_ID);

            // 6. Step 1 SQLState 23503 FK cascade -> DELETED_ENTITY + rollbackOnly
            NotificationEvent ev5 = sampleEvent(NotificationLog.TYPE_INCIDENT_OPENED, 1);
            when(jdbcTemplate.query(
                    eq(NotificationLogStore.INSERT_CLAIM_SQL),
                    any(RowMapper.class),
                    any(UUID.class),
                    eq(ev5.eventId()),
                    eq(ev5.incidentId()),
                    eq(ev5.userId()),
                    eq(ev5.notificationType()),
                    eq(45L)
            )).thenThrow(new DataIntegrityViolationException("fk", new SQLException("FK missing", "23503")));

            assertThat(store.claimForDelivery(ev5, 45L).status())
                    .isEqualTo(NotificationLogStore.ClaimStatus.DELETED_ENTITY);
            ArgumentCaptor<TransactionStatus> txStatusCaptor = ArgumentCaptor.forClass(TransactionStatus.class);
            verify(txManager, times(10)).commit(txStatusCaptor.capture());
            assertThat(txStatusCaptor.getAllValues().getLast().isRollbackOnly()).isTrue();

            // 7. Non-23503 DataIntegrityViolationException is rethrown
            NotificationEvent ev6 = sampleEvent(NotificationLog.TYPE_INCIDENT_OPENED, 1);
            when(jdbcTemplate.query(
                    eq(NotificationLogStore.INSERT_CLAIM_SQL),
                    any(RowMapper.class),
                    any(UUID.class),
                    eq(ev6.eventId()),
                    eq(ev6.incidentId()),
                    eq(ev6.userId()),
                    eq(ev6.notificationType()),
                    eq(45L)
            )).thenThrow(new DataIntegrityViolationException("check", new SQLException("Check failed", "23514")));
            assertThatThrownBy(() -> store.claimForDelivery(ev6, 45L))
                    .isInstanceOf(DataIntegrityViolationException.class);
        }

        @Test
        @SuppressWarnings("unchecked")
        void recordSkippedUnverifiedAndStatusUpdatesStripNulAndBindUtcTimestamps() throws Exception {
            JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
            PlatformTransactionManager txManager = mock(PlatformTransactionManager.class);
            TransactionTemplate txTemplate = recordingTxTemplate(txManager);
            Instant now = Instant.parse("2026-12-06T01:00:00Z");
            MutableClock clock = new MutableClock(now);
            NotificationLogStore store = new NotificationLogStore(jdbcTemplate, txTemplate, clock);

            // recordSkippedUnverified insert win
            NotificationEvent unverified = sampleEvent(NotificationLog.TYPE_INCIDENT_OPENED, 2);
            ResultSet idRs = mock(ResultSet.class);
            when(idRs.getObject("id", UUID.class)).thenReturn(UUID.randomUUID());
            when(jdbcTemplate.query(
                    eq(NotificationLogStore.INSERT_SKIPPED_UNVERIFIED_SQL),
                    any(RowMapper.class),
                    any(UUID.class),
                    eq(unverified.eventId()),
                    eq(unverified.incidentId()),
                    eq(unverified.userId()),
                    eq(unverified.notificationType()),
                    eq("Recipient email is not verified")
            )).thenAnswer(inv -> List.of(((RowMapper<?>) inv.getArgument(1)).mapRow(idRs, 0)));
            assertThat(store.recordSkippedUnverified(unverified))
                    .isEqualTo(NotificationLogStore.SkipOutcome.SKIPPED);

            // markSent / markFailedRetryable / markDeadLetter SQL scoping, attempt_count fencing, NUL stripping, UTC OffsetDateTime binding
            assertThat(NotificationLogStore.MARK_SENT_SQL)
                    .contains("WHERE id = ?")
                    .contains("delivery_status = 'PENDING'")
                    .contains("attempt_count = ?");
            assertThat(NotificationLogStore.MARK_FAILED_RETRYABLE_SQL)
                    .contains("WHERE id = ?")
                    .contains("delivery_status = 'PENDING'")
                    .contains("attempt_count = ?");
            assertThat(NotificationLogStore.MARK_DEAD_LETTER_SQL)
                    .contains("WHERE id = ?")
                    .contains("delivery_status = 'PENDING'")
                    .contains("attempt_count = ?");

            UUID logId = UUID.randomUUID();
            Instant nextAttempt = now.plusSeconds(30);

            when(jdbcTemplate.update(eq(NotificationLogStore.MARK_SENT_SQL), any(PreparedStatementSetter.class)))
                    .thenAnswer(inv -> {
                        PreparedStatementSetter setter = inv.getArgument(1);
                        PreparedStatement ps = mock(PreparedStatement.class);
                        setter.setValues(ps);
                        verify(ps).setObject(1, OffsetDateTime.ofInstant(now, ZoneOffset.UTC), Types.TIMESTAMP_WITH_TIMEZONE);
                        verify(ps).setObject(2, logId);
                        verify(ps).setInt(3, 1);
                        return 1;
                    });
            assertThat(store.markSent(logId, 1)).isTrue();

            when(jdbcTemplate.update(
                    eq(NotificationLogStore.MARK_FAILED_RETRYABLE_SQL),
                    any(PreparedStatementSetter.class)
            )).thenAnswer(inv -> {
                PreparedStatementSetter setter = inv.getArgument(1);
                PreparedStatement ps = mock(PreparedStatement.class);
                setter.setValues(ps);
                verify(ps).setObject(
                        1, OffsetDateTime.ofInstant(nextAttempt, ZoneOffset.UTC), Types.TIMESTAMP_WITH_TIMEZONE);
                verify(ps).setObject(2, "SMTP 451 error", Types.VARCHAR);
                verify(ps).setObject(3, logId);
                verify(ps).setInt(4, 2);
                return 1;
            });
            assertThat(store.markFailedRetryable(logId, 2, nextAttempt, "SMTP\0 451\0 error")).isTrue();

            when(jdbcTemplate.update(eq(NotificationLogStore.MARK_DEAD_LETTER_SQL), any(PreparedStatementSetter.class)))
                    .thenAnswer(inv -> {
                        PreparedStatementSetter setter = inv.getArgument(1);
                        PreparedStatement ps = mock(PreparedStatement.class);
                        setter.setValues(ps);
                        verify(ps).setObject(1, "SMTP 550 permanent", Types.VARCHAR);
                        verify(ps).setObject(2, logId);
                        verify(ps).setInt(3, 3);
                        return 1;
                    });
            assertThat(store.markDeadLetter(logId, 3, "SMTP\0 550\0 permanent")).isTrue();
        }

        @Test
        void markTransitionsReturnFalseOnStaleAttemptCountAndConstructorRejectsNullTxManager() {
            JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
            assertThatThrownBy(() -> new NotificationLogStore(jdbcTemplate, (PlatformTransactionManager) null))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessageContaining("transactionManager");

            PlatformTransactionManager txManager = mock(PlatformTransactionManager.class);
            TransactionTemplate txTemplate = recordingTxTemplate(txManager);
            MutableClock clock = new MutableClock(Instant.parse("2026-12-06T01:00:00Z"));
            NotificationLogStore store = new NotificationLogStore(jdbcTemplate, txTemplate, clock);
            UUID logId = UUID.randomUUID();

            when(jdbcTemplate.update(any(String.class), any(PreparedStatementSetter.class))).thenReturn(0);

            assertThat(store.markSent(logId, 1)).isFalse();
            assertThat(store.markFailedRetryable(logId, 1, clock.instant(), "err")).isFalse();
            assertThat(store.markDeadLetter(logId, 1, "err")).isFalse();
        }
    }

    @Nested
    class NotificationKafkaConfigTests {

        @Test
        void isolatesKafkaBeansAndConfiguresPrimaryAndRetryContainerFactories() {
            // WR-01: Zero top-level ProducerFactory, ConsumerFactory, or KafkaTemplate @Beans
            List<Method> beanMethods = Arrays.stream(NotificationKafkaConfig.class.getDeclaredMethods())
                    .filter(m -> m.isAnnotationPresent(Bean.class))
                    .toList();
            assertThat(beanMethods)
                    .extracting(Method::getReturnType)
                    .doesNotContain(ProducerFactory.class, ConsumerFactory.class, KafkaTemplate.class);

            NotificationKafkaConfig config = new NotificationKafkaConfig();
            NotificationProperties props = new NotificationProperties();

            NotificationKafkaClients clients = config.notificationKafkaClients("localhost:9092");
            try {
                Map<String, Object> producerProps =
                        clients.kafkaTemplate().getProducerFactory().getConfigurationProperties();
                assertThat(producerProps)
                        .containsEntry(ProducerConfig.ACKS_CONFIG, "all")
                        .containsEntry(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true)
                        .containsEntry(ProducerConfig.MAX_BLOCK_MS_CONFIG, 2000)
                        .containsEntry(ProducerConfig.LINGER_MS_CONFIG, 5);
            } finally {
                clients.close();
            }

            ConcurrentKafkaListenerContainerFactory<String, String> primaryFactory =
                    config.notificationKafkaListenerContainerFactory("localhost:9092", props);
            assertThat(primaryFactory.isBatchListener()).isFalse();
            assertThat(primaryFactory.getConsumerFactory().getConfigurationProperties())
                    .containsEntry(ConsumerConfig.GROUP_ID_CONFIG, "notification-worker-group")
                    .containsEntry(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false)
                    .containsEntry(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
                    .containsEntry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 10)
                    .containsEntry(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 600_000);

            ConcurrentMessageListenerContainer<String, String> primaryContainer =
                    primaryFactory.createContainer(KafkaTopics.NOTIFICATIONS);
            assertThat(primaryContainer.isAutoStartup()).isFalse();
            assertThat(primaryContainer.getConcurrency()).isEqualTo(3);
            assertThat(primaryContainer.getContainerProperties().getAckMode())
                    .isEqualTo(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
            assertThat(primaryContainer.getCommonErrorHandler()).isInstanceOf(DefaultErrorHandler.class);
            assertThat(((DefaultErrorHandler) primaryContainer.getCommonErrorHandler()).isAckAfterHandle()).isFalse();

            ConcurrentKafkaListenerContainerFactory<String, String> retryFactory =
                    config.notificationRetryKafkaListenerContainerFactory("localhost:9092", props);
            assertThat(retryFactory.isBatchListener()).isFalse();
            assertThat(retryFactory.getConsumerFactory().getConfigurationProperties())
                    .containsEntry(ConsumerConfig.GROUP_ID_CONFIG, "notification-worker-group-retry")
                    .containsEntry(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false)
                    .containsEntry(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
                    .containsEntry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1)
                    .containsEntry(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 600_000);

            ConcurrentMessageListenerContainer<String, String> retryContainer =
                    retryFactory.createContainer(KafkaTopics.NOTIFICATIONS_RETRY);
            assertThat(retryContainer.isAutoStartup()).isFalse();
            assertThat(retryContainer.getConcurrency()).isEqualTo(KafkaTopics.NOTIFICATIONS_RETRY_PARTITIONS);
            assertThat(retryContainer.getContainerProperties().getAckMode())
                    .isEqualTo(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
            assertThat(retryContainer.getCommonErrorHandler()).isInstanceOf(DefaultErrorHandler.class);
            assertThat(((DefaultErrorHandler) retryContainer.getCommonErrorHandler()).isAckAfterHandle()).isFalse();
        }
    }

    @Nested
    class NotificationLifecycleTests {

        @Test
        void managesNotificationListenersStrictlyWhenNotificationRoleEnabled() {
            KafkaListenerEndpointRegistry registry = mock(KafkaListenerEndpointRegistry.class);
            MessageListenerContainer eventContainer = mock(MessageListenerContainer.class);
            MessageListenerContainer retryContainer = mock(MessageListenerContainer.class);
            when(registry.getListenerContainer(NotificationEventConsumer.LISTENER_ID)).thenReturn(eventContainer);
            when(registry.getListenerContainer(NotificationRetryConsumer.LISTENER_ID)).thenReturn(retryContainer);

            for (ProcessRoleProperties.Role nonNotificationRole : List.of(
                    ProcessRoleProperties.Role.API,
                    ProcessRoleProperties.Role.WORKER)) {
                ProcessRoleProperties roleProps = new ProcessRoleProperties();
                roleProps.setActive(nonNotificationRole);
                NotificationLifecycle lifecycle = new NotificationLifecycle(roleProps, registry);

                assertThat(lifecycle.getPhase()).isEqualTo(Integer.MAX_VALUE - 1);
                assertThat(lifecycle.isAutoStartup()).isFalse();
                lifecycle.start();
                assertThat(lifecycle.isRunning()).isFalse();
            }
            verify(eventContainer, never()).start();
            verify(retryContainer, never()).start();

            for (ProcessRoleProperties.Role enabledRole : List.of(
                    ProcessRoleProperties.Role.NOTIFICATION,
                    ProcessRoleProperties.Role.ALL)) {
                ProcessRoleProperties roleProps = new ProcessRoleProperties();
                roleProps.setActive(enabledRole);
                NotificationLifecycle lifecycle = new NotificationLifecycle(roleProps, registry);

                assertThat(lifecycle.isAutoStartup()).isTrue();
                when(eventContainer.isRunning()).thenReturn(false);
                when(retryContainer.isRunning()).thenReturn(false);
                lifecycle.start();
                assertThat(lifecycle.isRunning()).isTrue();

                when(eventContainer.isRunning()).thenReturn(true);
                when(retryContainer.isRunning()).thenReturn(true);
                lifecycle.stop();
                assertThat(lifecycle.isRunning()).isFalse();
            }
            verify(eventContainer, times(2)).start();
            verify(retryContainer, times(2)).start();
            verify(eventContainer, times(2)).stop();
            verify(retryContainer, times(2)).stop();
        }
    }

    @Nested
    class NotificationServiceAndConsumerTests {

        @Test
        void deliversIncidentOpenedAndResolvedOffTransactionAndRecordsMetricsInOrder() throws Exception {
            MutableClock clock = new MutableClock(Instant.parse("2026-12-06T01:00:00Z"));
            NotificationProperties props = new NotificationProperties();
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            NotificationMetrics metrics = new NotificationMetrics(registry);
            NotificationLogStore logStore = mock(NotificationLogStore.class);
            EmailSender emailSender = mock(EmailSender.class);
            List<ProducerRecord<String, String>> sent = new ArrayList<>();
            KafkaTemplate<String, String> kafkaTemplate = mockKafkaTemplate(sent, null);

            NotificationService service = new NotificationService(
                    logStore, emailSender, kafkaTemplate, props, OBJECT_MAPPER, metrics, clock);
            NotificationEventConsumer consumer = new NotificationEventConsumer(service);

            NotificationEvent opened = sampleEvent(NotificationLog.TYPE_INCIDENT_OPENED, null);
            EmailSender.NotificationContext openedCtx = sampleContext(opened, true, null, 3);
            UUID openedLogId = UUID.randomUUID();
            when(logStore.loadContext(opened)).thenReturn(Optional.of(openedCtx));
            when(logStore.claimForDelivery(opened, 45L))
                    .thenReturn(NotificationLogStore.ClaimResult.claimed(openedLogId, 1));
            when(emailSender.send(openedCtx)).thenReturn(EmailSender.EmailDeliveryResult.success());
            when(logStore.markSent(openedLogId, 1)).thenReturn(true);

            Acknowledgment ack1 = mock(Acknowledgment.class);
            consumer.onNotificationEvent(
                    new ConsumerRecord<>(
                            KafkaTopics.NOTIFICATIONS,
                            0,
                            1L,
                            opened.incidentId().toString(),
                            OBJECT_MAPPER.writeValueAsString(opened)
                    ),
                    ack1
            );

            InOrder ordered = inOrder(logStore, emailSender, ack1);
            ordered.verify(logStore).claimForDelivery(opened, 45L);
            ordered.verify(emailSender).send(openedCtx);
            ordered.verify(logStore).markSent(openedLogId, 1);
            ordered.verify(ack1).acknowledge();

            NotificationEvent resolved = sampleEvent(NotificationLog.TYPE_INCIDENT_RESOLVED, 3);
            EmailSender.NotificationContext resolvedCtx = sampleContext(resolved, true, null, 3);
            UUID resolvedLogId = UUID.randomUUID();
            when(logStore.loadContext(resolved)).thenReturn(Optional.of(resolvedCtx));
            when(logStore.claimForDelivery(resolved, 45L))
                    .thenReturn(NotificationLogStore.ClaimResult.claimed(resolvedLogId, 1));
            when(emailSender.send(resolvedCtx)).thenReturn(EmailSender.EmailDeliveryResult.success());
            when(logStore.markSent(resolvedLogId, 1)).thenReturn(true);

            Acknowledgment ack2 = mock(Acknowledgment.class);
            consumer.onNotificationEvent(
                    new ConsumerRecord<>(
                            KafkaTopics.NOTIFICATIONS,
                            0,
                            2L,
                            resolved.incidentId().toString(),
                            OBJECT_MAPPER.writeValueAsString(resolved)
                    ),
                    ack2
            );

            verify(logStore).markSent(resolvedLogId, 1);
            verify(ack2).acknowledge();
            assertThat(sent).isEmpty();
            assertThat(registry.get("monitor.urls.notification.emails.sent").counter().count()).isEqualTo(2.0);
            assertThat(registry.get("monitor.urls.notification.delivery.latency").timer().count()).isEqualTo(2L);
        }

        @Test
        void skipsTerminalUnverifiedAndDeletedEventsWithoutSendingEmail() throws Exception {
            MutableClock clock = new MutableClock(Instant.parse("2026-12-06T01:00:00Z"));
            NotificationProperties props = new NotificationProperties();
            NotificationLogStore logStore = mock(NotificationLogStore.class);
            EmailSender emailSender = mock(EmailSender.class);
            List<ProducerRecord<String, String>> sent = new ArrayList<>();
            NotificationService service = new NotificationService(
                    logStore, emailSender, mockKafkaTemplate(sent, null), props, OBJECT_MAPPER, null, clock);

            // 1. Terminal SENT / DEAD_LETTER / SKIPPED duplicate
            for (String terminal : List.of(
                    NotificationLog.STATUS_SENT,
                    NotificationLog.STATUS_DEAD_LETTER,
                    NotificationLog.STATUS_SKIPPED)) {
                NotificationEvent ev = sampleEvent(NotificationLog.TYPE_INCIDENT_OPENED, 3);
                when(logStore.loadContext(ev)).thenReturn(Optional.of(sampleContext(ev, true, null, 3)));
                when(logStore.claimForDelivery(ev, 45L))
                        .thenReturn(NotificationLogStore.ClaimResult.alreadyTerminal(terminal));
                Acknowledgment ack = mock(Acknowledgment.class);
                service.handleRecord(
                        new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS, 0, 1L, ev.incidentId().toString(),
                                OBJECT_MAPPER.writeValueAsString(ev)),
                        0,
                        ack
                );
                verify(ack).acknowledge();
            }

            // 2. Unverified recipient -> SKIPPED
            NotificationEvent unverified = sampleEvent(NotificationLog.TYPE_INCIDENT_OPENED, 2);
            when(logStore.loadContext(unverified)).thenReturn(Optional.of(sampleContext(unverified, false, null, 2)));
            when(logStore.recordSkippedUnverified(unverified)).thenReturn(NotificationLogStore.SkipOutcome.SKIPPED);
            Acknowledgment unverifiedAck = mock(Acknowledgment.class);
            service.handleRecord(
                    new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS, 0, 2L, unverified.incidentId().toString(),
                            OBJECT_MAPPER.writeValueAsString(unverified)),
                    0,
                    unverifiedAck
            );
            verify(logStore).recordSkippedUnverified(unverified);
            verify(unverifiedAck).acknowledge();

            // 3. Missing context & FK-deleted claim -> silent ack, zero DLQ/retry
            NotificationEvent missing = sampleEvent(NotificationLog.TYPE_INCIDENT_OPENED, 1);
            when(logStore.loadContext(missing)).thenReturn(Optional.empty());
            Acknowledgment missingAck = mock(Acknowledgment.class);
            service.handleRecord(
                    new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS, 0, 3L, missing.incidentId().toString(),
                            OBJECT_MAPPER.writeValueAsString(missing)),
                    0,
                    missingAck
            );
            verify(missingAck).acknowledge();

            NotificationEvent fkDeleted = sampleEvent(NotificationLog.TYPE_INCIDENT_OPENED, 1);
            when(logStore.loadContext(fkDeleted)).thenReturn(Optional.of(sampleContext(fkDeleted, true, null, 1)));
            when(logStore.claimForDelivery(fkDeleted, 45L)).thenReturn(NotificationLogStore.ClaimResult.deletedEntity());
            Acknowledgment fkAck = mock(Acknowledgment.class);
            service.handleRecord(
                    new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS, 0, 4L, fkDeleted.incidentId().toString(),
                            OBJECT_MAPPER.writeValueAsString(fkDeleted)),
                    0,
                    fkAck
            );
            verify(fkAck).acknowledge();

            verify(emailSender, never()).send(any());
            assertThat(sent).isEmpty();
        }

        @Test
        void routesMalformedEntityMismatchAndConflictingEventIdToDlqAndFailsUnackedOnBrokerError()
                throws Exception {
            MutableClock clock = new MutableClock(Instant.parse("2026-12-06T01:00:00Z"));
            NotificationProperties props = new NotificationProperties();
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            NotificationMetrics metrics = new NotificationMetrics(registry);
            NotificationLogStore logStore = mock(NotificationLogStore.class);
            EmailSender emailSender = mock(EmailSender.class);
            List<ProducerRecord<String, String>> sent = new ArrayList<>();
            NotificationService service = new NotificationService(
                    logStore, emailSender, mockKafkaTemplate(sent, null), props, OBJECT_MAPPER, metrics, clock);

            // 1. Poison payloads -> DLQ
            Acknowledgment malformedAck = mock(Acknowledgment.class);
            service.handleRecord(
                    new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS, 0, 1L, "bad-key", "{not-json"),
                    0,
                    malformedAck
            );
            verify(malformedAck).acknowledge();
            assertThat(headerValue(sent.get(0), NotificationService.HEADER_DLQ_REASON)).isEqualTo("malformed_json");

            Acknowledgment missingFieldsAck = mock(Acknowledgment.class);
            service.handleRecord(
                    new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS, 0, 2L, "k", "{\"notificationType\":\"INCIDENT_OPENED\"}"),
                    0,
                    missingFieldsAck
            );
            verify(missingFieldsAck).acknowledge();
            assertThat(headerValue(sent.get(1), NotificationService.HEADER_DLQ_REASON))
                    .isEqualTo("missing_required_fields");

            NotificationEvent invalidType = sampleEvent("UNKNOWN_TYPE", 1);
            Acknowledgment invalidTypeAck = mock(Acknowledgment.class);
            service.handleRecord(
                    new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS, 0, 3L, invalidType.incidentId().toString(),
                            OBJECT_MAPPER.writeValueAsString(invalidType)),
                    0,
                    invalidTypeAck
            );
            verify(invalidTypeAck).acknowledge();
            assertThat(headerValue(sent.get(2), NotificationService.HEADER_DLQ_REASON))
                    .isEqualTo("invalid_notification_type");

            // 2. Entity mismatch -> DLQ
            NotificationEvent mismatch = sampleEvent(NotificationLog.TYPE_INCIDENT_OPENED, 2);
            EmailSender.NotificationContext mismatchedCtx = new EmailSender.NotificationContext(
                    mismatch.eventId(),
                    mismatch.incidentId(),
                    UUID.randomUUID(), // differs from event.monitorRequestId()
                    mismatch.userId(),
                    mismatch.notificationType(),
                    mismatch.occurredAt(),
                    2,
                    "verified@example.com",
                    true,
                    "API",
                    "https://api.example.com",
                    "Ping",
                    "/ping",
                    "GET",
                    mismatch.occurredAt(),
                    null,
                    2
            );
            when(logStore.loadContext(mismatch)).thenReturn(Optional.of(mismatchedCtx));
            Acknowledgment mismatchAck = mock(Acknowledgment.class);
            service.handleRecord(
                    new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS, 0, 4L, mismatch.incidentId().toString(),
                            OBJECT_MAPPER.writeValueAsString(mismatch)),
                    0,
                    mismatchAck
            );
            verify(mismatchAck).acknowledge();
            assertThat(headerValue(sent.get(3), NotificationService.HEADER_DLQ_REASON)).isEqualTo("entity_mismatch");

            // 3. Conflicting event_id -> DLQ
            NotificationEvent conflict = sampleEvent(NotificationLog.TYPE_INCIDENT_OPENED, 2);
            when(logStore.loadContext(conflict)).thenReturn(Optional.of(sampleContext(conflict, true, null, 2)));
            when(logStore.claimForDelivery(conflict, 45L))
                    .thenReturn(NotificationLogStore.ClaimResult.conflictingEventId());
            Acknowledgment conflictAck = mock(Acknowledgment.class);
            service.handleRecord(
                    new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS, 0, 5L, conflict.incidentId().toString(),
                            OBJECT_MAPPER.writeValueAsString(conflict)),
                    0,
                    conflictAck
            );
            verify(conflictAck).acknowledge();
            assertThat(headerValue(sent.get(4), NotificationService.HEADER_DLQ_REASON))
                    .isEqualTo("conflicting_event_id");

            assertThat(registry.get("monitor.urls.notification.dead.letter").counter().count()).isEqualTo(5.0);

            // 4. Broker send failure on DLQ throws IllegalStateException WITHOUT ack
            NotificationService failingBrokerService = new NotificationService(
                    logStore, emailSender, mockKafkaTemplate(new ArrayList<>(), KafkaTopics.NOTIFICATIONS_DLQ),
                    props, OBJECT_MAPPER, metrics, clock);
            Acknowledgment failedBrokerAck = mock(Acknowledgment.class);
            assertThatThrownBy(() -> failingBrokerService.handleRecord(
                    new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS, 0, 6L, "k", "{bad"),
                    0,
                    failedBrokerAck
            )).isInstanceOf(IllegalStateException.class);
            verify(failedBrokerAck, never()).acknowledge();
        }

        @Test
        void retriesTransientFailuresWith10s30s90sBackoffSanitizesPiiAndRoutesPermanentOrExhaustedToDlq()
                throws Exception {
            MutableClock clock = new MutableClock(Instant.parse("2026-12-06T01:00:00Z"));
            NotificationProperties props = new NotificationProperties();
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            NotificationMetrics metrics = new NotificationMetrics(registry);
            NotificationLogStore logStore = mock(NotificationLogStore.class);
            EmailSender emailSender = mock(EmailSender.class);
            List<ProducerRecord<String, String>> sent = new ArrayList<>();
            NotificationService service = new NotificationService(
                    logStore, emailSender, mockKafkaTemplate(sent, null), props, OBJECT_MAPPER, metrics, clock);

            NotificationEvent ev = sampleEvent(NotificationLog.TYPE_INCIDENT_OPENED, 3);
            EmailSender.NotificationContext ctx = sampleContext(ev, true, null, 3);
            String payload = OBJECT_MAPPER.writeValueAsString(ev);
            UUID logId = UUID.randomUUID();
            when(logStore.loadContext(ev)).thenReturn(Optional.of(ctx));
            when(logStore.claimForDelivery(ev, 45L))
                    .thenReturn(NotificationLogStore.ClaimResult.claimed(logId, 1));
            when(logStore.markFailedRetryable(eq(logId), eq(1), any(Instant.class), any())).thenReturn(true);
            when(logStore.markDeadLetter(eq(logId), eq(1), any())).thenReturn(true);
            when(emailSender.send(ctx)).thenReturn(EmailSender.EmailDeliveryResult.retryableFailure(
                    "smtp_4xx",
                    "SMTP 451 for verified.user@example.com\0 " + "x".repeat(600)
            ));

            // Attempt 0 -> retry 1 (10s)
            Acknowledgment ack0 = mock(Acknowledgment.class);
            service.handleRecord(new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS, 0, 1L, ev.incidentId().toString(), payload), 0, ack0);
            verify(logStore).markFailedRetryable(eq(logId), eq(1), eq(clock.instant().plusMillis(10_000L)), any());
            verify(ack0).acknowledge();

            // Attempt 1 -> retry 2 (30s)
            Acknowledgment ack1 = mock(Acknowledgment.class);
            service.handleRecord(new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS_RETRY, 0, 2L, ev.incidentId().toString(), payload), 1, ack1);
            verify(logStore).markFailedRetryable(eq(logId), eq(1), eq(clock.instant().plusMillis(30_000L)), any());
            verify(ack1).acknowledge();

            // Attempt 2 -> retry 3 (90s)
            Acknowledgment ack2 = mock(Acknowledgment.class);
            service.handleRecord(new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS_RETRY, 0, 3L, ev.incidentId().toString(), payload), 2, ack2);
            verify(logStore).markFailedRetryable(eq(logId), eq(1), eq(clock.instant().plusMillis(90_000L)), any());
            verify(ack2).acknowledge();

            // Attempt 3 -> exhausted -> DEAD_LETTER + DLQ
            Acknowledgment ack3 = mock(Acknowledgment.class);
            service.handleRecord(new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS_RETRY, 0, 4L, ev.incidentId().toString(), payload), 3, ack3);
            verify(logStore).markDeadLetter(eq(logId), eq(1), any());
            verify(ack3).acknowledge();

            assertThat(sent).hasSize(4);
            assertThat(sent.get(0).topic()).isEqualTo(KafkaTopics.NOTIFICATIONS_RETRY);
            assertThat(headerValue(sent.get(0), NotificationService.HEADER_RETRY_ATTEMPT)).isEqualTo("1");
            assertThat(headerValue(sent.get(0), NotificationService.HEADER_RETRY_NOT_BEFORE_MS))
                    .isEqualTo(Long.toString(clock.millis() + 10_000L));
            assertThat(headerValue(sent.get(0), NotificationService.HEADER_RETRY_ERROR))
                    .contains("[REDACTED]")
                    .doesNotContain("verified.user@example.com", "\0")
                    .hasSizeLessThanOrEqualTo(500);

            assertThat(headerValue(sent.get(1), NotificationService.HEADER_RETRY_ATTEMPT)).isEqualTo("2");
            assertThat(headerValue(sent.get(1), NotificationService.HEADER_RETRY_NOT_BEFORE_MS))
                    .isEqualTo(Long.toString(clock.millis() + 30_000L));
            assertThat(headerValue(sent.get(2), NotificationService.HEADER_RETRY_ATTEMPT)).isEqualTo("3");
            assertThat(headerValue(sent.get(2), NotificationService.HEADER_RETRY_NOT_BEFORE_MS))
                    .isEqualTo(Long.toString(clock.millis() + 90_000L));

            assertThat(sent.get(3).topic()).isEqualTo(KafkaTopics.NOTIFICATIONS_DLQ);
            assertThat(headerValue(sent.get(3), NotificationService.HEADER_DLQ_REASON)).isEqualTo("retry_exhausted");
            assertThat(headerValue(sent.get(3), NotificationService.HEADER_DLQ_ERROR))
                    .doesNotContain("verified.user@example.com", "\0")
                    .hasSizeLessThanOrEqualTo(500);

            // Immediate permanent failure -> DEAD_LETTER + DLQ without retry
            NotificationEvent permEv = sampleEvent(NotificationLog.TYPE_INCIDENT_RESOLVED, 3);
            EmailSender.NotificationContext permCtx = sampleContext(permEv, true, null, 3);
            UUID permLogId = UUID.randomUUID();
            when(logStore.loadContext(permEv)).thenReturn(Optional.of(permCtx));
            when(logStore.claimForDelivery(permEv, 45L))
                    .thenReturn(NotificationLogStore.ClaimResult.claimed(permLogId, 1));
            when(logStore.markDeadLetter(permLogId, 1, "550 bad recipient")).thenReturn(true);
            when(emailSender.send(permCtx)).thenReturn(
                    EmailSender.EmailDeliveryResult.permanentFailure("smtp_5xx", "550 bad recipient"));
            Acknowledgment permAck = mock(Acknowledgment.class);
            service.handleRecord(
                    new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS, 0, 5L, permEv.incidentId().toString(),
                            OBJECT_MAPPER.writeValueAsString(permEv)),
                    0,
                    permAck
            );
            verify(logStore).markDeadLetter(permLogId, 1, "550 bad recipient");
            verify(permAck).acknowledge();
            assertThat(sent.get(4).topic()).isEqualTo(KafkaTopics.NOTIFICATIONS_DLQ);
            assertThat(headerValue(sent.get(4), NotificationService.HEADER_DLQ_REASON)).isEqualTo("smtp_5xx");

            assertThat(registry.get("monitor.urls.notification.delivery.failures").counter().count()).isEqualTo(5.0);
            assertThat(registry.get("monitor.urls.notification.retries").counter().count()).isEqualTo(3.0);
            assertThat(registry.get("monitor.urls.notification.dead.letter").counter().count()).isEqualTo(2.0);
        }

        @Test
        void handlesActiveLeaseInFlightAndInterruptedBrokerAwaitWithoutAcking() throws Exception {
            MutableClock clock = new MutableClock(Instant.parse("2026-12-06T01:00:00Z"));
            NotificationProperties props = new NotificationProperties();
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            NotificationMetrics metrics = new NotificationMetrics(registry);
            NotificationLogStore logStore = mock(NotificationLogStore.class);
            EmailSender emailSender = mock(EmailSender.class);
            List<ProducerRecord<String, String>> sent = new ArrayList<>();
            NotificationService service = new NotificationService(
                    logStore, emailSender, mockKafkaTemplate(sent, null), props, OBJECT_MAPPER, metrics, clock);

            NotificationEvent ev = sampleEvent(NotificationLog.TYPE_INCIDENT_OPENED, 2);
            when(logStore.loadContext(ev)).thenReturn(Optional.of(sampleContext(ev, true, null, 2)));
            when(logStore.claimForDelivery(ev, 45L))
                    .thenReturn(NotificationLogStore.ClaimResult.activeLeaseInFlight());
            String payload = OBJECT_MAPPER.writeValueAsString(ev);

            // Attempt 0 < maxAttempts(3) -> routes to notifications.retry and acks
            Acknowledgment activeAck = mock(Acknowledgment.class);
            service.handleRecord(
                    new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS, 0, 1L, ev.incidentId().toString(), payload),
                    0,
                    activeAck
            );
            verify(activeAck).acknowledge();
            assertThat(sent).hasSize(1);
            assertThat(sent.get(0).topic()).isEqualTo(KafkaTopics.NOTIFICATIONS_RETRY);
            assertThat(headerValue(sent.get(0), NotificationService.HEADER_RETRY_ATTEMPT)).isEqualTo("1");

            // Attempt 3 >= maxAttempts(3) -> throws IllegalStateException without ack
            Acknowledgment maxActiveAck = mock(Acknowledgment.class);
            assertThatThrownBy(() -> service.handleRecord(
                    new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS_RETRY, 0, 2L, ev.incidentId().toString(), payload),
                    3,
                    maxActiveAck
            )).isInstanceOf(IllegalStateException.class);
            verify(maxActiveAck, never()).acknowledge();

            // InterruptedException during broker .get() -> restores interrupt flag and returns without ack
            @SuppressWarnings("unchecked")
            KafkaTemplate<String, String> blockingTemplate = mock(KafkaTemplate.class);
            CountDownLatch sendCalled = new CountDownLatch(1);
            when(blockingTemplate.send(any(ProducerRecord.class))).thenAnswer(inv -> {
                sendCalled.countDown();
                return new CompletableFuture<SendResult<String, String>>();
            });
            NotificationService blockingService = new NotificationService(
                    logStore, emailSender, blockingTemplate, props, OBJECT_MAPPER, metrics, clock);
            Acknowledgment interruptAck = mock(Acknowledgment.class);
            Thread callerThread = Thread.currentThread();
            Thread interrupter = new Thread(() -> {
                try {
                    if (sendCalled.await(2, TimeUnit.SECONDS)) {
                        Thread.sleep(15L);
                        callerThread.interrupt();
                    }
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            });
            interrupter.start();
            try {
                blockingService.handleRecord(
                        new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS, 0, 3L, "k", "{malformed"),
                        0,
                        interruptAck
                );
                assertThat(Thread.currentThread().isInterrupted()).isTrue();
            } finally {
                Thread.interrupted();
                interrupter.join(2000);
            }
            verify(interruptAck, never()).acknowledge();
        }

        @Test
        void dlqBrokerFailureDoesNotCommitDeadLetterOrAck() throws Exception {
            MutableClock clock = new MutableClock(Instant.parse("2026-12-06T01:00:00Z"));
            NotificationProperties props = new NotificationProperties();
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            NotificationMetrics metrics = new NotificationMetrics(registry);
            NotificationLogStore logStore = mock(NotificationLogStore.class);
            EmailSender emailSender = mock(EmailSender.class);
            NotificationService service = new NotificationService(
                    logStore,
                    emailSender,
                    mockKafkaTemplate(new ArrayList<>(), KafkaTopics.NOTIFICATIONS_DLQ),
                    props,
                    OBJECT_MAPPER,
                    metrics,
                    clock
            );

            // (a1) Permanent failure + Kafka DLQ broker error -> markDeadLetter never called, no ack
            NotificationEvent permEv = sampleEvent(NotificationLog.TYPE_INCIDENT_OPENED, 2);
            EmailSender.NotificationContext permCtx = sampleContext(permEv, true, null, 2);
            UUID permLogId = UUID.randomUUID();
            when(logStore.loadContext(permEv)).thenReturn(Optional.of(permCtx));
            when(logStore.claimForDelivery(permEv, 45L))
                    .thenReturn(NotificationLogStore.ClaimResult.claimed(permLogId, 1));
            when(emailSender.send(permCtx)).thenReturn(
                    EmailSender.EmailDeliveryResult.permanentFailure("smtp_5xx", "550 permanent error"));

            Acknowledgment permAck = mock(Acknowledgment.class);
            assertThatThrownBy(() -> service.handleRecord(
                    new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS, 0, 1L, permEv.incidentId().toString(),
                            OBJECT_MAPPER.writeValueAsString(permEv)),
                    0,
                    permAck
            )).isInstanceOf(IllegalStateException.class);
            verify(logStore, never()).markDeadLetter(any(), anyInt(), any());
            verify(permAck, never()).acknowledge();

            // (a2) Retry exhaustion + Kafka DLQ broker error -> markDeadLetter never called, no ack
            NotificationEvent exhEv = sampleEvent(NotificationLog.TYPE_INCIDENT_OPENED, 2);
            EmailSender.NotificationContext exhCtx = sampleContext(exhEv, true, null, 2);
            UUID exhLogId = UUID.randomUUID();
            when(logStore.loadContext(exhEv)).thenReturn(Optional.of(exhCtx));
            when(logStore.claimForDelivery(exhEv, 45L))
                    .thenReturn(NotificationLogStore.ClaimResult.claimed(exhLogId, 4));
            when(emailSender.send(exhCtx)).thenReturn(
                    EmailSender.EmailDeliveryResult.retryableFailure("smtp_4xx", "451 temp"));

            Acknowledgment exhAck = mock(Acknowledgment.class);
            assertThatThrownBy(() -> service.handleRecord(
                    new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS_RETRY, 0, 2L, exhEv.incidentId().toString(),
                            OBJECT_MAPPER.writeValueAsString(exhEv)),
                    3,
                    exhAck
            )).isInstanceOf(IllegalStateException.class);
            verify(logStore, never()).markDeadLetter(any(), anyInt(), any());
            verify(exhAck, never()).acknowledge();
            assertThat(registry.get("monitor.urls.notification.dead.letter").counter().count()).isZero();
        }

        @Test
        void retryBrokerFailureDoesNotCommitFailedRetryableOrAck() throws Exception {
            MutableClock clock = new MutableClock(Instant.parse("2026-12-06T01:00:00Z"));
            NotificationProperties props = new NotificationProperties();
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            NotificationMetrics metrics = new NotificationMetrics(registry);
            NotificationLogStore logStore = mock(NotificationLogStore.class);
            EmailSender emailSender = mock(EmailSender.class);
            NotificationService service = new NotificationService(
                    logStore,
                    emailSender,
                    mockKafkaTemplate(new ArrayList<>(), KafkaTopics.NOTIFICATIONS_RETRY),
                    props,
                    OBJECT_MAPPER,
                    metrics,
                    clock
            );

            NotificationEvent ev = sampleEvent(NotificationLog.TYPE_INCIDENT_OPENED, 2);
            EmailSender.NotificationContext ctx = sampleContext(ev, true, null, 2);
            UUID logId = UUID.randomUUID();
            when(logStore.loadContext(ev)).thenReturn(Optional.of(ctx));
            when(logStore.claimForDelivery(ev, 45L))
                    .thenReturn(NotificationLogStore.ClaimResult.claimed(logId, 1));
            when(emailSender.send(ctx)).thenReturn(
                    EmailSender.EmailDeliveryResult.retryableFailure("smtp_421", "421 try later"));

            Acknowledgment ack = mock(Acknowledgment.class);
            assertThatThrownBy(() -> service.handleRecord(
                    new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS, 0, 1L, ev.incidentId().toString(),
                            OBJECT_MAPPER.writeValueAsString(ev)),
                    0,
                    ack
            )).isInstanceOf(IllegalStateException.class);

            verify(logStore, never()).markFailedRetryable(any(), anyInt(), any(), any());
            verify(ack, never()).acknowledge();
            assertThat(registry.get("monitor.urls.notification.retries").counter().count()).isZero();
        }

        @Test
        void staleAttemptCountSuppressesMetricIncrementsAndMarkSentAck() throws Exception {
            MutableClock clock = new MutableClock(Instant.parse("2026-12-06T01:00:00Z"));
            NotificationProperties props = new NotificationProperties();
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            NotificationMetrics metrics = new NotificationMetrics(registry);
            NotificationLogStore logStore = mock(NotificationLogStore.class);
            EmailSender emailSender = mock(EmailSender.class);
            List<ProducerRecord<String, String>> sent = new ArrayList<>();
            NotificationService service = new NotificationService(
                    logStore,
                    emailSender,
                    mockKafkaTemplate(sent, null),
                    props,
                    OBJECT_MAPPER,
                    metrics,
                    clock
            );

            // 1. Stale markSent -> returns false -> no emailsSent metric, no ack
            NotificationEvent sentEv = sampleEvent(NotificationLog.TYPE_INCIDENT_OPENED, 1);
            EmailSender.NotificationContext sentCtx = sampleContext(sentEv, true, null, 1);
            UUID sentLogId = UUID.randomUUID();
            when(logStore.loadContext(sentEv)).thenReturn(Optional.of(sentCtx));
            when(logStore.claimForDelivery(sentEv, 45L))
                    .thenReturn(NotificationLogStore.ClaimResult.claimed(sentLogId, 1));
            when(emailSender.send(sentCtx)).thenReturn(EmailSender.EmailDeliveryResult.success());
            when(logStore.markSent(sentLogId, 1)).thenReturn(false);

            Acknowledgment sentAck = mock(Acknowledgment.class);
            service.handleRecord(
                    new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS, 0, 1L, sentEv.incidentId().toString(),
                            OBJECT_MAPPER.writeValueAsString(sentEv)),
                    0,
                    sentAck
            );
            verify(logStore).markSent(sentLogId, 1);
            verify(sentAck, never()).acknowledge();
            assertThat(registry.get("monitor.urls.notification.emails.sent").counter().count()).isZero();

            // 2. Stale markFailedRetryable -> returns false -> no retries metric
            NotificationEvent retryEv = sampleEvent(NotificationLog.TYPE_INCIDENT_OPENED, 1);
            EmailSender.NotificationContext retryCtx = sampleContext(retryEv, true, null, 1);
            UUID retryLogId = UUID.randomUUID();
            when(logStore.loadContext(retryEv)).thenReturn(Optional.of(retryCtx));
            when(logStore.claimForDelivery(retryEv, 45L))
                    .thenReturn(NotificationLogStore.ClaimResult.claimed(retryLogId, 1));
            when(emailSender.send(retryCtx)).thenReturn(
                    EmailSender.EmailDeliveryResult.retryableFailure("smtp_421", "421 busy"));
            when(logStore.markFailedRetryable(eq(retryLogId), eq(1), any(Instant.class), any())).thenReturn(false);

            Acknowledgment retryAck = mock(Acknowledgment.class);
            service.handleRecord(
                    new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS, 0, 2L, retryEv.incidentId().toString(),
                            OBJECT_MAPPER.writeValueAsString(retryEv)),
                    0,
                    retryAck
            );
            verify(logStore).markFailedRetryable(eq(retryLogId), eq(1), any(Instant.class), any());
            verify(retryAck).acknowledge();
            assertThat(registry.get("monitor.urls.notification.retries").counter().count()).isZero();

            // 3. Stale markDeadLetter (permanent + retry_exhausted) -> returns false -> no deadLetter metric
            NotificationEvent dlqEv = sampleEvent(NotificationLog.TYPE_INCIDENT_RESOLVED, 1);
            EmailSender.NotificationContext dlqCtx = sampleContext(dlqEv, true, null, 1);
            UUID dlqLogId = UUID.randomUUID();
            when(logStore.loadContext(dlqEv)).thenReturn(Optional.of(dlqCtx));
            when(logStore.claimForDelivery(dlqEv, 45L))
                    .thenReturn(NotificationLogStore.ClaimResult.claimed(dlqLogId, 1));
            when(emailSender.send(dlqCtx)).thenReturn(
                    EmailSender.EmailDeliveryResult.permanentFailure("smtp_5xx", "550 unknown"));
            when(logStore.markDeadLetter(dlqLogId, 1, "550 unknown")).thenReturn(false);

            Acknowledgment dlqAck = mock(Acknowledgment.class);
            service.handleRecord(
                    new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS, 0, 3L, dlqEv.incidentId().toString(),
                            OBJECT_MAPPER.writeValueAsString(dlqEv)),
                    0,
                    dlqAck
            );
            verify(logStore).markDeadLetter(dlqLogId, 1, "550 unknown");
            verify(dlqAck).acknowledge();
            assertThat(registry.get("monitor.urls.notification.dead.letter").counter().count()).isZero();
        }

        @Test
        void routesExpiredRetentionWindowEventsToDlqWithoutClaimOrEmailSend() throws Exception {
            Instant now = Instant.parse("2026-12-06T01:00:00Z");
            MutableClock clock = new MutableClock(now);
            NotificationProperties props = new NotificationProperties(); // default retentionDays=90
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            NotificationMetrics metrics = new NotificationMetrics(registry);
            NotificationLogStore logStore = mock(NotificationLogStore.class);
            EmailSender emailSender = mock(EmailSender.class);
            List<ProducerRecord<String, String>> sent = new ArrayList<>();
            NotificationService service = new NotificationService(
                    logStore, emailSender, mockKafkaTemplate(sent, null), props, OBJECT_MAPPER, metrics, clock);

            // 1. Event older than 90 days (90d + 1s ago) -> DLQ with expired_retention_window, no DB claim or email
            NotificationEvent expired = new NotificationEvent(
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    NotificationLog.TYPE_INCIDENT_OPENED,
                    now.minus(Duration.ofDays(90)).minusSeconds(1),
                    3
            );
            assertThat(service.shouldSkipRetrySleep(expired)).isTrue();

            Acknowledgment expiredAck = mock(Acknowledgment.class);
            service.handleRecord(
                    new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS, 0, 10L, expired.incidentId().toString(),
                            OBJECT_MAPPER.writeValueAsString(expired)),
                    0,
                    expiredAck
            );

            verify(expiredAck).acknowledge();
            verify(logStore, never()).loadContext(any());
            verify(logStore, never()).claimForDelivery(any(), anyLong());
            verify(emailSender, never()).send(any());
            assertThat(sent).hasSize(1);
            assertThat(sent.get(0).topic()).isEqualTo(KafkaTopics.NOTIFICATIONS_DLQ);
            assertThat(sent.get(0).key()).isEqualTo(expired.incidentId().toString());
            assertThat(headerValue(sent.get(0), NotificationService.HEADER_DLQ_REASON))
                    .isEqualTo("expired_retention_window");
            assertThat(registry.get("monitor.urls.notification.dead.letter").counter().count()).isEqualTo(1.0);

            // 2. Event inside retention window (exact cutoff boundary now - 90d) -> delivered normally
            NotificationEvent boundary = new NotificationEvent(
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    NotificationLog.TYPE_INCIDENT_RESOLVED,
                    now.minus(Duration.ofDays(90)),
                    2
            );
            EmailSender.NotificationContext boundaryCtx = sampleContext(boundary, true, boundary.occurredAt(), 2);
            UUID boundaryLogId = UUID.randomUUID();
            when(logStore.loadContext(boundary)).thenReturn(Optional.of(boundaryCtx));
            when(logStore.claimForDelivery(boundary, 45L))
                    .thenReturn(NotificationLogStore.ClaimResult.claimed(boundaryLogId, 1));
            when(emailSender.send(boundaryCtx)).thenReturn(EmailSender.EmailDeliveryResult.success());
            when(logStore.markSent(boundaryLogId, 1)).thenReturn(true);

            Acknowledgment boundaryAck = mock(Acknowledgment.class);
            service.handleRecord(
                    new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS, 0, 11L, boundary.incidentId().toString(),
                            OBJECT_MAPPER.writeValueAsString(boundary)),
                    0,
                    boundaryAck
            );

            verify(logStore).claimForDelivery(boundary, 45L);
            verify(emailSender).send(boundaryCtx);
            verify(logStore).markSent(boundaryLogId, 1);
            verify(boundaryAck).acknowledge();
            assertThat(registry.get("monitor.urls.notification.emails.sent").counter().count()).isEqualTo(1.0);

            // 3. Broker failure on expired-event DLQ publish leaves offset unacked and does not increment DLQ metric
            NotificationService failingBrokerService = new NotificationService(
                    logStore,
                    emailSender,
                    mockKafkaTemplate(new ArrayList<>(), KafkaTopics.NOTIFICATIONS_DLQ),
                    props,
                    OBJECT_MAPPER,
                    metrics,
                    clock
            );
            Acknowledgment unacked = mock(Acknowledgment.class);
            assertThatThrownBy(() -> failingBrokerService.handleRecord(
                    new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS, 0, 12L, expired.incidentId().toString(),
                            OBJECT_MAPPER.writeValueAsString(expired)),
                    0,
                    unacked
            )).isInstanceOf(IllegalStateException.class);
            verify(unacked, never()).acknowledge();
            assertThat(registry.get("monitor.urls.notification.dead.letter").counter().count()).isEqualTo(1.0);
        }
    }

    @Nested
    class NotificationRetryConsumerTests {

        @Test
        void sleepsExactBoundedDelaysBypassesTerminalOrMalformedAndPreservesInterruptWithoutAck() throws Exception {
            MutableClock clock = new MutableClock(Instant.parse("2026-12-06T01:00:00Z"));
            NotificationProperties props = new NotificationProperties();
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            NotificationMetrics metrics = new NotificationMetrics(registry);
            NotificationLogStore logStore = mock(NotificationLogStore.class);
            EmailSender emailSender = mock(EmailSender.class);
            List<ProducerRecord<String, String>> sent = new ArrayList<>();
            NotificationService service = new NotificationService(
                    logStore, emailSender, mockKafkaTemplate(sent, null), props, OBJECT_MAPPER, metrics, clock);

            AtomicLong lastSleptMs = new AtomicLong(-1L);
            AtomicBoolean shouldThrowInterrupt = new AtomicBoolean(false);
            NotificationRetryConsumer retryConsumer = new NotificationRetryConsumer(
                    service,
                    props,
                    clock,
                    ms -> {
                        if (shouldThrowInterrupt.get()) {
                            throw new InterruptedException("sleep interrupted");
                        }
                        lastSleptMs.set(ms);
                    }
            );

            // 1. Verifies exact remaining 10s / 30s / 90s delays and clamping to 90_000ms
            NotificationEvent ev = sampleEvent(NotificationLog.TYPE_INCIDENT_OPENED, 3);
            EmailSender.NotificationContext ctx = sampleContext(ev, true, null, 3);
            UUID logId = UUID.randomUUID();
            when(logStore.findDeliveryStatus(ev.incidentId(), ev.notificationType()))
                    .thenReturn(Optional.of(NotificationLog.STATUS_FAILED_RETRYABLE));
            when(logStore.loadContext(ev)).thenReturn(Optional.of(ctx));
            when(logStore.claimForDelivery(ev, 45L))
                    .thenReturn(NotificationLogStore.ClaimResult.claimed(logId, 2));
            when(logStore.markSent(logId, 2)).thenReturn(true);
            when(emailSender.send(ctx)).thenReturn(EmailSender.EmailDeliveryResult.success());
            String payload = OBJECT_MAPPER.writeValueAsString(ev);

            for (long expectedDelay : List.of(10_000L, 30_000L, 90_000L)) {
                lastSleptMs.set(-1L);
                RecordHeaders headers = new RecordHeaders();
                headers.add(NotificationService.HEADER_RETRY_ATTEMPT, "1".getBytes(StandardCharsets.UTF_8));
                headers.add(NotificationService.HEADER_RETRY_NOT_BEFORE_MS,
                        Long.toString(clock.millis() + expectedDelay).getBytes(StandardCharsets.UTF_8));
                Acknowledgment ack = mock(Acknowledgment.class);
                retryConsumer.onRetryMessage(
                        new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS_RETRY, 0, 1L, 0L, null, 0, 0,
                                ev.incidentId().toString(), payload, headers, Optional.empty()),
                        ack
                );
                assertThat(lastSleptMs.get()).isEqualTo(expectedDelay);
                verify(ack).acknowledge();
            }

            // Excessive notBeforeMs clamped strictly to 90_000L
            lastSleptMs.set(-1L);
            RecordHeaders clampedHeaders = new RecordHeaders();
            clampedHeaders.add(NotificationService.HEADER_RETRY_ATTEMPT, "2".getBytes(StandardCharsets.UTF_8));
            clampedHeaders.add(NotificationService.HEADER_RETRY_NOT_BEFORE_MS,
                    Long.toString(clock.millis() + 500_000L).getBytes(StandardCharsets.UTF_8));
            Acknowledgment clampedAck = mock(Acknowledgment.class);
            retryConsumer.onRetryMessage(
                    new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS_RETRY, 0, 2L, 0L, null, 0, 0,
                            ev.incidentId().toString(), payload, clampedHeaders, Optional.empty()),
                    clampedAck
            );
            assertThat(lastSleptMs.get()).isEqualTo(90_000L);
            verify(clampedAck).acknowledge();

            // 2. Bypasses sleeper when already terminal (SENT)
            lastSleptMs.set(-1L);
            when(logStore.findDeliveryStatus(ev.incidentId(), ev.notificationType()))
                    .thenReturn(Optional.of(NotificationLog.STATUS_SENT));
            when(logStore.claimForDelivery(ev, 45L))
                    .thenReturn(NotificationLogStore.ClaimResult.alreadyTerminal(NotificationLog.STATUS_SENT));
            Acknowledgment terminalAck = mock(Acknowledgment.class);
            retryConsumer.onRetryMessage(
                    new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS_RETRY, 0, 3L, 0L, null, 0, 0,
                            ev.incidentId().toString(), payload, clampedHeaders, Optional.empty()),
                    terminalAck
            );
            assertThat(lastSleptMs.get()).isEqualTo(-1L);
            verify(terminalAck).acknowledge();

            // 3. Bypasses sleeper on malformed payload -> DLQ
            lastSleptMs.set(-1L);
            Acknowledgment malformedAck = mock(Acknowledgment.class);
            retryConsumer.onRetryMessage(
                    new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS_RETRY, 0, 4L, 0L, null, 0, 0,
                            "bad-key", "{bad-json", clampedHeaders, Optional.empty()),
                    malformedAck
            );
            assertThat(lastSleptMs.get()).isEqualTo(-1L);
            verify(malformedAck).acknowledge();
            assertThat(sent).hasSize(1);
            assertThat(sent.get(0).topic()).isEqualTo(KafkaTopics.NOTIFICATIONS_DLQ);

            // 4. InterruptedException restores interrupt flag without acking or calling EmailSender
            NotificationEvent intEv = sampleEvent(NotificationLog.TYPE_INCIDENT_OPENED, 3);
            when(logStore.findDeliveryStatus(intEv.incidentId(), intEv.notificationType()))
                    .thenReturn(Optional.of(NotificationLog.STATUS_FAILED_RETRYABLE));
            when(logStore.loadContext(intEv)).thenReturn(Optional.of(sampleContext(intEv, true, null, 3)));
            shouldThrowInterrupt.set(true);
            RecordHeaders intHeaders = new RecordHeaders();
            intHeaders.add(NotificationService.HEADER_RETRY_ATTEMPT, "1".getBytes(StandardCharsets.UTF_8));
            intHeaders.add(NotificationService.HEADER_RETRY_NOT_BEFORE_MS,
                    Long.toString(clock.millis() + 10_000L).getBytes(StandardCharsets.UTF_8));
            Acknowledgment interruptAck = mock(Acknowledgment.class);
            try {
                retryConsumer.onRetryMessage(
                        new ConsumerRecord<>(KafkaTopics.NOTIFICATIONS_RETRY, 0, 5L, 0L, null, 0, 0,
                                intEv.incidentId().toString(), OBJECT_MAPPER.writeValueAsString(intEv),
                                intHeaders, Optional.empty()),
                        interruptAck
                );
                assertThat(Thread.currentThread().isInterrupted()).isTrue();
            } finally {
                Thread.interrupted();
            }
            verify(interruptAck, never()).acknowledge();
            verify(logStore, never()).claimForDelivery(eq(intEv), anyLong());
        }
    }

    @Nested
    class NotificationRetentionJobTests {

        @Test
        void loopsBatchedDeletionUntilLessThanBatchSizeDeletedAndUpdatesMetric() {
            Instant now = Instant.parse("2026-12-08T10:00:00Z");
            JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
            NotificationProperties props = new NotificationProperties();
            props.setRetentionDays(90);
            props.setRetentionDeleteBatchSize(500);
            ProcessRoleProperties roleProps = new ProcessRoleProperties();
            roleProps.setActive(ProcessRoleProperties.Role.NOTIFICATION);
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            NotificationMetrics metrics = new NotificationMetrics(registry);
            Clock fixedClock = Clock.fixed(now, ZoneOffset.UTC);

            NotificationRetentionJob job = new NotificationRetentionJob(
                    jdbcTemplate, props, roleProps, metrics, fixedClock);

            AtomicInteger calls = new AtomicInteger(0);
            when(jdbcTemplate.update(eq(NotificationRetentionJob.DELETE_TERMINAL_LOGS_BATCH_SQL), any(), eq(500)))
                    .thenAnswer(inv -> switch (calls.getAndIncrement()) {
                        case 0 -> 500;
                        case 1 -> 500;
                        default -> 125;
                    });

            job.runRetentionCleanup();

            verify(jdbcTemplate, times(3)).update(
                    eq(NotificationRetentionJob.DELETE_TERMINAL_LOGS_BATCH_SQL),
                    eq(OffsetDateTime.ofInstant(now.minus(Duration.ofDays(90)), ZoneOffset.UTC)),
                    eq(500));
            assertThat(registry.get("monitor.urls.notification.retention.deleted").counter().count())
                    .isEqualTo(1125.0);

            // Role gate skips cleanup when NOTIFICATION is not enabled
            roleProps.setActive(ProcessRoleProperties.Role.API);
            job.runRetentionCleanup();
            roleProps.setActive(ProcessRoleProperties.Role.RESULT);
            job.runRetentionCleanup();
            verify(jdbcTemplate, times(3)).update(
                    eq(NotificationRetentionJob.DELETE_TERMINAL_LOGS_BATCH_SQL), any(), anyInt());
        }

        @Test
        void supportsTwoArgAndThreeArgOverloadsAndCapsScheduledCleanupAtMaxBatches() {
            Instant now = Instant.parse("2026-12-08T10:00:00Z");
            JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
            NotificationProperties props = new NotificationProperties();
            props.setRetentionDays(90);
            props.setRetentionDeleteBatchSize(100);
            ProcessRoleProperties roleProps = new ProcessRoleProperties();
            roleProps.setActive(ProcessRoleProperties.Role.NOTIFICATION);
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            NotificationMetrics metrics = new NotificationMetrics(registry);
            Clock fixedClock = Clock.fixed(now, ZoneOffset.UTC);

            NotificationRetentionJob job = new NotificationRetentionJob(
                    jdbcTemplate, props, roleProps, metrics, fixedClock);

            when(jdbcTemplate.update(eq(NotificationRetentionJob.DELETE_TERMINAL_LOGS_BATCH_SQL), any(), eq(100)))
                    .thenReturn(100);

            job.runRetentionCleanup();

            verify(jdbcTemplate, times(NotificationRetentionJob.DEFAULT_MAX_CLEANUP_BATCHES)).update(
                    eq(NotificationRetentionJob.DELETE_TERMINAL_LOGS_BATCH_SQL), any(), eq(100));
            assertThat(registry.get("monitor.urls.notification.retention.deleted").counter().count())
                    .isEqualTo(NotificationRetentionJob.DEFAULT_MAX_CLEANUP_BATCHES * 100.0);

            // Verify 2-arg overload continues until deleted < batchSize without 50-batch cap
            AtomicInteger twoArgCalls = new AtomicInteger(0);
            when(jdbcTemplate.update(eq(NotificationRetentionJob.DELETE_TERMINAL_LOGS_BATCH_SQL), any(), eq(50)))
                    .thenAnswer(inv -> twoArgCalls.getAndIncrement() < 55 ? 50 : 12);

            long twoArgDeleted = job.pruneTerminalLogsOlderThan(now.minus(Duration.ofDays(90)), 50);
            assertThat(twoArgDeleted).isEqualTo(55L * 50L + 12L);
            verify(jdbcTemplate, times(56)).update(
                    eq(NotificationRetentionJob.DELETE_TERMINAL_LOGS_BATCH_SQL), any(), eq(50));

            // Verify 3-arg overload bounds and argument validation
            assertThatThrownBy(() -> job.pruneTerminalLogsOlderThan(null, 100))
                    .isInstanceOf(NullPointerException.class);
            assertThatThrownBy(() -> job.pruneTerminalLogsOlderThan(now, 0))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> job.pruneTerminalLogsOlderThan(now, 100, 0))
                    .isInstanceOf(IllegalArgumentException.class);
        }

        @Test
        void usesSkipLockedTerminalOnlyPredicateRecordsCommittedBatchesAndIsolatesDbErrors() {
            assertThat(NotificationRetentionJob.DELETE_TERMINAL_LOGS_BATCH_SQL)
                    .contains("FOR UPDATE SKIP LOCKED")
                    .contains("delivery_status IN ('SENT', 'SKIPPED', 'DEAD_LETTER')")
                    .contains("updated_at < ?")
                    .doesNotContain("PENDING", "FAILED_RETRYABLE", "incidents");

            Instant now = Instant.parse("2026-12-08T10:00:00Z");
            JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
            NotificationProperties props = new NotificationProperties();
            props.setRetentionDeleteBatchSize(100);
            ProcessRoleProperties roleProps = new ProcessRoleProperties();
            roleProps.setActive(ProcessRoleProperties.Role.NOTIFICATION);
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            NotificationMetrics metrics = new NotificationMetrics(registry);
            Clock fixedClock = Clock.fixed(now, ZoneOffset.UTC);

            NotificationRetentionJob job = new NotificationRetentionJob(
                    jdbcTemplate, props, roleProps, metrics, fixedClock);

            AtomicInteger calls = new AtomicInteger(0);
            when(jdbcTemplate.update(eq(NotificationRetentionJob.DELETE_TERMINAL_LOGS_BATCH_SQL), any(), eq(100)))
                    .thenAnswer(inv -> {
                        if (calls.getAndIncrement() == 0) {
                            return 100;
                        }
                        throw new QueryTimeoutException("transient lock timeout");
                    });

            job.runRetentionCleanup();

            // Batch 1 committed 100 rows before batch 2 failed -> metric still incremented, no exception propagated
            assertThat(registry.get("monitor.urls.notification.retention.deleted").counter().count())
                    .isEqualTo(100.0);
        }

        @Test
        void notificationConfigEnablesSchedulingOutsideTestProfileOnly() {
            new ApplicationContextRunner()
                    .withUserConfiguration(NotificationConfig.class)
                    .withPropertyValues("spring.profiles.active=notification")
                    .run(ctx -> {
                        assertThat(ctx).hasNotFailed();
                        assertThat(ctx).hasSingleBean(NotificationProperties.class);
                        assertThat(ctx).hasSingleBean(ScheduledAnnotationBeanPostProcessor.class);
                    });

            new ApplicationContextRunner()
                    .withUserConfiguration(NotificationConfig.class)
                    .withPropertyValues("spring.profiles.active=test")
                    .run(ctx -> {
                        assertThat(ctx).hasNotFailed();
                        assertThat(ctx).hasSingleBean(NotificationProperties.class);
                        assertThat(ctx.getBeansOfType(ScheduledAnnotationBeanPostProcessor.class)).isEmpty();
                    });
        }
    }
}
