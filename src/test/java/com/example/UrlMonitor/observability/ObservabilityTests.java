package com.example.UrlMonitor.observability;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.LoggingEvent;
import ch.qos.logback.core.ConsoleAppender;
import ch.qos.logback.core.encoder.Encoder;
import com.example.UrlMonitor.common.ProcessRoleProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.logging.LoggingInitializationContext;
import org.springframework.boot.logging.logback.LogbackLoggingSystem;
import org.springframework.boot.logging.logback.StructuredLogEncoder;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.servlet.HandlerInterceptor;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ObservabilityTests {

    private static final Set<String> FORBIDDEN_HIGH_CARDINALITY_TAGS = Set.of(
            "monitorRequestId",
            "monitor_request_id",
            "url",
            "executionId",
            "execution_id",
            "email",
            "userId",
            "user_id"
    );

    @Test
    void processRoleCommonTagFilter() {
        ObservabilityConfig config = new ObservabilityConfig();

        for (ProcessRoleProperties.Role role : ProcessRoleProperties.Role.values()) {
            ProcessRoleProperties props = new ProcessRoleProperties();
            props.setActive(role);

            @SuppressWarnings("unchecked")
            ObjectProvider<ProcessRoleProperties> provider = mock(ObjectProvider.class);
            when(provider.getIfAvailable()).thenReturn(props);

            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            registry.config().meterFilter(config.processRoleCommonTagFilter(provider));

            Counter counter = Counter.builder("monitor.urls.test.counter").register(registry);
            assertThat(counter.getId().getTag("process_role"))
                    .isEqualTo(role.name().toLowerCase(Locale.ROOT));
        }

        @SuppressWarnings("unchecked")
        ObjectProvider<ProcessRoleProperties> nullProvider = mock(ObjectProvider.class);
        when(nullProvider.getIfAvailable()).thenReturn(null);

        SimpleMeterRegistry fallbackRegistry = new SimpleMeterRegistry();
        fallbackRegistry.config().meterFilter(config.processRoleCommonTagFilter(nullProvider));

        Counter fallbackCounter = Counter.builder("monitor.urls.test.fallback").register(fallbackRegistry);
        assertThat(fallbackCounter.getId().getTag("process_role")).isEqualTo("all");
    }

    @Test
    void allMetricsUseBoundedTagsAndPrefix() {
        ObservabilityConfig config = new ObservabilityConfig();
        ProcessRoleProperties props = new ProcessRoleProperties();
        props.setActive(ProcessRoleProperties.Role.WORKER);

        @SuppressWarnings("unchecked")
        ObjectProvider<ProcessRoleProperties> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(props);

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        registry.config().meterFilter(config.processRoleCommonTagFilter(provider));

        SchedulerMetrics schedulerMetrics = new SchedulerMetrics(registry);
        schedulerMetrics.recordTickLag(Duration.ofMillis(12));
        schedulerMetrics.recordTickLagMs(15);
        schedulerMetrics.recordTickDuration(Duration.ofMillis(5));
        schedulerMetrics.recordTickDurationMs(6);
        schedulerMetrics.incrementDueJobs();
        schedulerMetrics.incrementDueJobs(2);
        schedulerMetrics.recordSchedulingDelay(Duration.ofMillis(8));
        schedulerMetrics.recordSchedulingDelayMs(9);
        schedulerMetrics.setTimingWheelEntries(100);
        schedulerMetrics.setInFlightDispatches(3);
        schedulerMetrics.recordKafkaPublishLatency(Duration.ofMillis(4), true);
        schedulerMetrics.recordKafkaPublishLatency(Duration.ofMillis(4), false);
        schedulerMetrics.incrementDispatchRetry();
        schedulerMetrics.incrementDispatchExpired();
        schedulerMetrics.recordConfigEventLag(Duration.ofMillis(7));
        schedulerMetrics.recordConfigEventLagMs(7);
        schedulerMetrics.incrementConfigEvent("applied");
        schedulerMetrics.incrementConfigEvent("ignored_duplicate");
        schedulerMetrics.incrementConfigEvent("ignored_stale");
        schedulerMetrics.incrementConfigEvent("malformed");
        schedulerMetrics.recordStartupRecoveryDuration(Duration.ofMillis(50));
        schedulerMetrics.incrementMissedExecutionsRecovered(1);
        schedulerMetrics.incrementMissedExecutionsSkipped(2);
        schedulerMetrics.setOutboxBacklog(4);
        schedulerMetrics.incrementOutboxPublishSuccess();
        schedulerMetrics.incrementOutboxPublishFailure();
        schedulerMetrics.incrementOutboxPublishRetry();

        WorkerMetrics workerMetrics = new WorkerMetrics(registry);
        workerMetrics.incrementActiveConcurrency();
        workerMetrics.decrementActiveConcurrency();
        workerMetrics.setActiveConcurrency(2);
        workerMetrics.recordRequestDuration(Duration.ofMillis(25));
        workerMetrics.recordRequestDurationMs(30);
        workerMetrics.incrementTimeouts();
        workerMetrics.incrementNetworkErrors();
        workerMetrics.recordHttpStatus(200);
        workerMetrics.recordHttpStatus(404);
        workerMetrics.recordHttpStatus(503);
        workerMetrics.incrementStaleJobsDiscarded();
        workerMetrics.incrementResultsPublishedSuccess();
        workerMetrics.incrementResultsPublishedFailure();
        workerMetrics.incrementRetryEnqueued();
        workerMetrics.incrementRetryExhausted();
        workerMetrics.incrementDlq("malformed");
        workerMetrics.incrementDlq("retry_exhausted");
        workerMetrics.incrementDlq("decrypt_error");
        workerMetrics.incrementDlq("other");
        workerMetrics.incrementConfigCacheHit();
        workerMetrics.incrementConfigCacheMiss();
        workerMetrics.incrementConfigCacheInvalidated();

        ResultProcessorMetrics resultMetrics = new ResultProcessorMetrics(registry);
        resultMetrics.recordProcessingLatency(Duration.ofMillis(14));
        resultMetrics.recordProcessingLatencyMs(18);
        resultMetrics.incrementInserted();
        resultMetrics.incrementInserted(2);
        resultMetrics.incrementDuplicates();
        resultMetrics.incrementOutOfOrderSkipped();
        resultMetrics.incrementRetentionDeleted(5);
        resultMetrics.incrementDlq();
        resultMetrics.incrementIncidentOpened();
        resultMetrics.incrementIncidentResolved();
        resultMetrics.incrementNotificationPublished(true);
        resultMetrics.incrementNotificationPublished(false);
        resultMetrics.setBacklog(3);

        NotificationMetrics notificationMetrics = new NotificationMetrics(registry);
        notificationMetrics.incrementEmailsSent();
        notificationMetrics.incrementDeliveryFailures();
        notificationMetrics.incrementRetries();
        notificationMetrics.incrementDeadLetter();
        notificationMetrics.recordDeliveryLatency(Duration.ofMillis(40));
        notificationMetrics.recordDeliveryLatencyMs(45);

        List<Meter> meters = registry.getMeters();
        assertThat(meters).isNotEmpty();

        for (Meter meter : meters) {
            assertThat(meter.getId().getName()).startsWith("monitor.urls.");
            assertThat(meter.getId().getTag("process_role")).isEqualTo("worker");
            for (Tag tag : meter.getId().getTags()) {
                assertThat(FORBIDDEN_HIGH_CARDINALITY_TAGS)
                        .as("High-cardinality tag %s on meter %s", tag.getKey(), meter.getId().getName())
                        .doesNotContain(tag.getKey());
            }
        }
    }

    @Test
    void logbackSpringProfilesEmitEcsJsonInDockerAndConsoleInLocal() throws Exception {
        LogbackLoggingSystem loggingSystem = new LogbackLoggingSystem(getClass().getClassLoader());
        JsonMapper jsonMapper = JsonMapper.builder().build();

        try {
            // 1. Docker profile: StructuredLogEncoder (ECS JSON) + processRole + MDC fields
            MockEnvironment dockerEnv = new MockEnvironment();
            dockerEnv.setActiveProfiles("docker");
            dockerEnv.setProperty("logging.structured.json.add.processRole", "worker");

            loggingSystem.cleanUp();
            loggingSystem.beforeInitialize();
            loggingSystem.initialize(
                    new LoggingInitializationContext(dockerEnv),
                    "classpath:logback-spring.xml",
                    null);

            LoggerContext context = (LoggerContext) LoggerFactory.getILoggerFactory();
            Logger rootLogger = context.getLogger(Logger.ROOT_LOGGER_NAME);
            @SuppressWarnings("unchecked")
            ConsoleAppender<ILoggingEvent> dockerAppender =
                    (ConsoleAppender<ILoggingEvent>) rootLogger.getAppender("CONSOLE");
            assertThat(dockerAppender).isNotNull();
            Encoder<ILoggingEvent> dockerEncoder = dockerAppender.getEncoder();
            assertThat(dockerEncoder).isInstanceOf(StructuredLogEncoder.class);

            assertThat(context.getLogger("com.example.UrlMonitor").getLevel()).isEqualTo(Level.INFO);
            assertThat(context.getLogger("org.springframework").getLevel()).isEqualTo(Level.WARN);
            assertThat(context.getLogger("org.hibernate").getLevel()).isEqualTo(Level.WARN);
            assertThat(context.getLogger("org.apache.kafka").getLevel()).isEqualTo(Level.WARN);

            Logger appLogger = context.getLogger("com.example.UrlMonitor.observability.StructuredTest");
            UUID userId = UUID.randomUUID();
            MDC.put(ObservabilityMdcFilter.MDC_REQUEST_ID, "req-ecs-42");
            MDC.put(ObservabilityMdcFilter.MDC_HTTP_METHOD, "POST");
            MDC.put(ObservabilityMdcFilter.MDC_HTTP_PATH, "/api/v1/monitors");
            MDC.put(ObservabilityMdcFilter.MDC_USER_ID, userId.toString());

            String jsonLine;
            try {
                LoggingEvent event = new LoggingEvent(
                        Logger.FQCN,
                        appLogger,
                        Level.INFO,
                        "Monitor check completed",
                        null,
                        null);
                event.prepareForDeferredProcessing();
                jsonLine = new String(dockerEncoder.encode(event), StandardCharsets.UTF_8).trim();
            } finally {
                MDC.clear();
            }

            JsonNode json = jsonMapper.readTree(jsonLine);
            assertThat(json.hasNonNull("@timestamp")).isTrue();
            assertThat(json.path("log").path("level").asText()).isEqualTo("INFO");
            assertThat(json.path("message").asText()).isEqualTo("Monitor check completed");
            assertThat(json.path("processRole").asText()).isEqualTo("worker");
            assertThat(json.path("requestId").asText()).isEqualTo("req-ecs-42");
            assertThat(json.path("httpMethod").asText()).isEqualTo("POST");
            assertThat(json.path("httpPath").asText()).isEqualTo("/api/v1/monitors");
            assertThat(json.path("userId").asText()).isEqualTo(userId.toString());

            // 2. Production profile: StructuredLogEncoder (ECS JSON) alongside docker/prod
            MockEnvironment productionEnv = new MockEnvironment();
            productionEnv.setActiveProfiles("production");
            productionEnv.setProperty("logging.structured.json.add.processRole", "api");

            loggingSystem.cleanUp();
            loggingSystem.beforeInitialize();
            loggingSystem.initialize(
                    new LoggingInitializationContext(productionEnv),
                    "classpath:logback-spring.xml",
                    null);

            LoggerContext prodContext = (LoggerContext) LoggerFactory.getILoggerFactory();
            @SuppressWarnings("unchecked")
            ConsoleAppender<ILoggingEvent> prodAppender =
                    (ConsoleAppender<ILoggingEvent>) prodContext.getLogger(Logger.ROOT_LOGGER_NAME).getAppender("CONSOLE");
            assertThat(prodAppender).isNotNull();
            assertThat(prodAppender.getEncoder()).isInstanceOf(StructuredLogEncoder.class);

            // 3. Local profile: human-readable console-appender (not StructuredLogEncoder)
            MockEnvironment localEnv = new MockEnvironment();
            localEnv.setActiveProfiles("local");

            loggingSystem.cleanUp();
            loggingSystem.beforeInitialize();
            loggingSystem.initialize(
                    new LoggingInitializationContext(localEnv),
                    "classpath:logback-spring.xml",
                    null);

            LoggerContext localContext = (LoggerContext) LoggerFactory.getILoggerFactory();
            @SuppressWarnings("unchecked")
            ConsoleAppender<ILoggingEvent> localAppender =
                    (ConsoleAppender<ILoggingEvent>) localContext.getLogger(Logger.ROOT_LOGGER_NAME).getAppender("CONSOLE");
            assertThat(localAppender).isNotNull();
            assertThat(localAppender.getEncoder()).isNotInstanceOf(StructuredLogEncoder.class);

            assertThat(localContext.getLogger("com.example.UrlMonitor").getLevel()).isEqualTo(Level.INFO);
            assertThat(localContext.getLogger("org.springframework").getLevel()).isEqualTo(Level.WARN);
            assertThat(localContext.getLogger("org.hibernate").getLevel()).isEqualTo(Level.WARN);
            assertThat(localContext.getLogger("org.apache.kafka").getLevel()).isEqualTo(Level.WARN);

            LoggingEvent localEvent = new LoggingEvent(
                    Logger.FQCN,
                    localContext.getLogger("com.example.UrlMonitor.observability.LocalTest"),
                    Level.INFO,
                    "Readable console output",
                    null,
                    null);
            localEvent.prepareForDeferredProcessing();
            String consoleLine = new String(localAppender.getEncoder().encode(localEvent), StandardCharsets.UTF_8);
            assertThat(consoleLine).contains("INFO").contains("Readable console output");
            assertThat(consoleLine.trim()).doesNotStartWith("{");
        } finally {
            MDC.clear();
            MockEnvironment testEnv = new MockEnvironment();
            testEnv.setActiveProfiles("test");
            loggingSystem.cleanUp();
            loggingSystem.beforeInitialize();
            loggingSystem.initialize(
                    new LoggingInitializationContext(testEnv),
                    "classpath:logback-spring.xml",
                    null);
        }
    }

    @Test
    void observabilityMdcFilterPopulatesOpaqueIdsWithoutLeakingQueriesAndClearsFinally() throws Exception {
        ObservabilityMdcFilter filter = new ObservabilityMdcFilter();
        HandlerInterceptor interceptor = filter.userIdMdcInterceptor();
        UUID userId = UUID.randomUUID();

        try {
            // 1. Valid X-Request-Id, query string stripped, UUID principal populated via interceptor
            MockHttpServletRequest validRequest = new MockHttpServletRequest("GET", "/api/v1/monitors");
            validRequest.setQueryString("token=secret-query-value");
            validRequest.addHeader(ObservabilityMdcFilter.REQUEST_ID_HEADER, "req-123");
            MockHttpServletResponse validResponse = new MockHttpServletResponse();

            SecurityContextHolder.getContext().setAuthentication(
                    new UsernamePasswordAuthenticationToken(userId, null, List.of()));

            AtomicReference<String> seenRequestId = new AtomicReference<>();
            AtomicReference<String> seenMethod = new AtomicReference<>();
            AtomicReference<String> seenPath = new AtomicReference<>();
            AtomicReference<String> seenUserId = new AtomicReference<>();

            FilterChain chain = (req, res) -> {
                seenRequestId.set(MDC.get(ObservabilityMdcFilter.MDC_REQUEST_ID));
                seenMethod.set(MDC.get(ObservabilityMdcFilter.MDC_HTTP_METHOD));
                seenPath.set(MDC.get(ObservabilityMdcFilter.MDC_HTTP_PATH));
                try {
                    interceptor.preHandle((MockHttpServletRequest) req, (MockHttpServletResponse) res, new Object());
                    seenUserId.set(MDC.get(ObservabilityMdcFilter.MDC_USER_ID));
                    interceptor.afterCompletion((MockHttpServletRequest) req, (MockHttpServletResponse) res, new Object(), null);
                } catch (Exception ex) {
                    throw new ServletException(ex);
                }
                assertThat(MDC.get(ObservabilityMdcFilter.MDC_USER_ID)).isNull();
            };

            filter.doFilter(validRequest, validResponse, chain);

            assertThat(seenRequestId.get()).isEqualTo("req-123");
            assertThat(validResponse.getHeader(ObservabilityMdcFilter.REQUEST_ID_HEADER)).isEqualTo("req-123");
            assertThat(seenMethod.get()).isEqualTo("GET");
            assertThat(seenPath.get()).isEqualTo("/api/v1/monitors");
            assertThat(seenPath.get()).doesNotContain("secret-query-value");
            assertThat(seenUserId.get()).isEqualTo(userId.toString());
            assertThat(MDC.getCopyOfContextMap()).isNullOrEmpty();

            // 2. Adversarial CRLF / oversized X-Request-Id + non-UUID principal ("not-a-uuid")
            MockHttpServletRequest adversarialRequest = new MockHttpServletRequest("POST", "/api/v1/monitors");
            adversarialRequest.addHeader(ObservabilityMdcFilter.REQUEST_ID_HEADER, "req-1\r\nforged=true");
            MockHttpServletResponse adversarialResponse = new MockHttpServletResponse();

            SecurityContextHolder.getContext().setAuthentication(
                    new UsernamePasswordAuthenticationToken("not-a-uuid", null, List.of()));

            AtomicReference<String> sanitizedReqId = new AtomicReference<>();
            AtomicReference<String> nonUuidUserId = new AtomicReference<>();

            filter.doFilter(adversarialRequest, adversarialResponse, (req, res) -> {
                sanitizedReqId.set(MDC.get(ObservabilityMdcFilter.MDC_REQUEST_ID));
                try {
                    interceptor.preHandle((MockHttpServletRequest) req, (MockHttpServletResponse) res, new Object());
                    nonUuidUserId.set(MDC.get(ObservabilityMdcFilter.MDC_USER_ID));
                    interceptor.afterCompletion((MockHttpServletRequest) req, (MockHttpServletResponse) res, new Object(), null);
                } catch (Exception ex) {
                    throw new ServletException(ex);
                }
            });

            assertThat(UUID.fromString(sanitizedReqId.get())).isNotNull();
            assertThat(sanitizedReqId.get()).doesNotContain("\r").doesNotContain("\n").doesNotContain("forged");
            assertThat(adversarialResponse.getHeader(ObservabilityMdcFilter.REQUEST_ID_HEADER)).isEqualTo(sanitizedReqId.get());
            assertThat(nonUuidUserId.get()).isNull();
            assertThat(MDC.getCopyOfContextMap()).isNullOrEmpty();

            // 3. Oversized X-Request-Id (>64 chars) rejected and replaced, MDC cleared even on downstream exception
            MockHttpServletRequest oversizedRequest = new MockHttpServletRequest("DELETE", "/api/v1/monitors/1");
            oversizedRequest.addHeader(ObservabilityMdcFilter.REQUEST_ID_HEADER, "a".repeat(65));
            MockHttpServletResponse oversizedResponse = new MockHttpServletResponse();

            assertThatThrownBy(() -> filter.doFilter(oversizedRequest, oversizedResponse, (req, res) -> {
                assertThat(MDC.get(ObservabilityMdcFilter.MDC_REQUEST_ID)).hasSize(36);
                throw new ServletException("boom");
            })).isInstanceOf(ServletException.class);

            assertThat(MDC.get(ObservabilityMdcFilter.MDC_REQUEST_ID)).isNull();
            assertThat(MDC.get(ObservabilityMdcFilter.MDC_HTTP_METHOD)).isNull();
            assertThat(MDC.get(ObservabilityMdcFilter.MDC_HTTP_PATH)).isNull();
            assertThat(MDC.get(ObservabilityMdcFilter.MDC_USER_ID)).isNull();
        } finally {
            SecurityContextHolder.clearContext();
            MDC.clear();
        }
    }
}
