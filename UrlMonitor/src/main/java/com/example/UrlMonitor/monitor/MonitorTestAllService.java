package com.example.UrlMonitor.monitor;

import com.example.UrlMonitor.common.ErrorMessageSanitizer;
import com.example.UrlMonitor.messaging.CheckDueEvent;
import com.example.UrlMonitor.messaging.CheckResultEvent;
import com.example.UrlMonitor.worker.ConfigDecryptionException;
import com.example.UrlMonitor.worker.HttpCheckExecutor;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Executes an on-demand concurrent dry-run of a monitor's endpoints via the isolated
 * {@code testAllHttpCheckExecutor} without persisting results, mutating incidents, or
 * advancing scheduler checkpoints (Phase 5.1: A2, M-1, MON-05, T-05.1-05..07).
 */
@Service
@Profile("!test")
public class MonitorTestAllService {

    private static final String OUTCOME_SUCCESS = "success";
    private static final String OUTCOME_PARTIAL_FAILURE = "partial_failure";
    private static final String OUTCOME_EMPTY = "empty";

    private final MonitorRepository monitorRepository;
    private final MonitorRequestRepository monitorRequestRepository;
    private final TransactionTemplate readOnlyTransactionTemplate;
    private final HttpCheckExecutor testAllExecutor;
    private final MonitorProperties monitorProperties;
    private final Clock clock;
    private final Timer durationTimer;
    private final Map<String, Counter> executionCounters;

    @Autowired
    public MonitorTestAllService(
            MonitorRepository monitorRepository,
            MonitorRequestRepository monitorRequestRepository,
            PlatformTransactionManager transactionManager,
            @Qualifier("testAllHttpCheckExecutor") HttpCheckExecutor testAllExecutor,
            MonitorProperties monitorProperties,
            ObjectProvider<MeterRegistry> meterRegistryProvider) {
        this(
                monitorRepository,
                monitorRequestRepository,
                createReadOnlyTransactionTemplate(transactionManager),
                testAllExecutor,
                monitorProperties,
                Clock.systemUTC(),
                meterRegistryProvider != null ? meterRegistryProvider.getIfAvailable() : null
        );
    }

    MonitorTestAllService(
            MonitorRepository monitorRepository,
            MonitorRequestRepository monitorRequestRepository,
            TransactionTemplate readOnlyTransactionTemplate,
            HttpCheckExecutor testAllExecutor,
            MonitorProperties monitorProperties,
            Clock clock) {
        this(
                monitorRepository,
                monitorRequestRepository,
                readOnlyTransactionTemplate,
                testAllExecutor,
                monitorProperties,
                clock,
                null
        );
    }

    MonitorTestAllService(
            MonitorRepository monitorRepository,
            MonitorRequestRepository monitorRequestRepository,
            TransactionTemplate readOnlyTransactionTemplate,
            HttpCheckExecutor testAllExecutor,
            MonitorProperties monitorProperties,
            Clock clock,
            MeterRegistry meterRegistry) {
        this.monitorRepository = Objects.requireNonNull(monitorRepository, "monitorRepository must not be null");
        this.monitorRequestRepository = Objects.requireNonNull(
                monitorRequestRepository, "monitorRequestRepository must not be null");
        if (readOnlyTransactionTemplate != null) {
            readOnlyTransactionTemplate.setReadOnly(true);
        }
        this.readOnlyTransactionTemplate = readOnlyTransactionTemplate;
        this.testAllExecutor = Objects.requireNonNull(testAllExecutor, "testAllExecutor must not be null");
        this.monitorProperties = Objects.requireNonNull(monitorProperties, "monitorProperties must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        if (meterRegistry != null) {
            this.durationTimer = Timer.builder("monitor.urls.testall.duration")
                    .description("Duration of on-demand monitor test-all dry-run executions")
                    .publishPercentileHistogram()
                    .register(meterRegistry);
            this.executionCounters = Map.of(
                    OUTCOME_SUCCESS, executionCounter(meterRegistry, OUTCOME_SUCCESS),
                    OUTCOME_PARTIAL_FAILURE, executionCounter(meterRegistry, OUTCOME_PARTIAL_FAILURE),
                    OUTCOME_EMPTY, executionCounter(meterRegistry, OUTCOME_EMPTY)
            );
        } else {
            this.durationTimer = null;
            this.executionCounters = Map.of();
        }
    }

    private static Counter executionCounter(MeterRegistry registry, String outcome) {
        return Counter.builder("monitor.urls.testall.executions")
                .description("Total on-demand monitor test-all dry-run executions by outcome")
                .tag("outcome", outcome)
                .register(registry);
    }

    public MonitorTestAllResponse testAll(UUID userId, UUID monitorId, boolean includeInactive) {
        Objects.requireNonNull(userId, "userId must not be null");
        Objects.requireNonNull(monitorId, "monitorId must not be null");

        long executionStartNanos = System.nanoTime();
        TestAllSnapshot snapshot = readOnlyTransactionTemplate != null
                ? readOnlyTransactionTemplate.execute(status -> loadSnapshot(userId, monitorId, includeInactive))
                : loadSnapshot(userId, monitorId, includeInactive);

        Instant testedAt = clock.instant();
        if (snapshot == null || snapshot.endpoints().isEmpty()) {
            recordMetrics(OUTCOME_EMPTY, System.nanoTime() - executionStartNanos);
            return new MonitorTestAllResponse(monitorId, testedAt, 0, 0, 0, List.of());
        }

        List<EndpointSnapshot> endpoints = snapshot.endpoints();
        long overallTimeoutMs = monitorProperties.getTestAll().getOverallTimeoutMs();
        long startNanos = System.nanoTime();

        List<CompletableFuture<CheckResultEvent>> rawFutures = new ArrayList<>(endpoints.size());
        List<CompletableFuture<MonitorTestAllResponse.EndpointTestResult>> mappedFutures =
                new ArrayList<>(endpoints.size());

        for (EndpointSnapshot endpoint : endpoints) {
            MonitorExecutionTarget target = new MonitorExecutionTarget(
                    endpoint.id(),
                    endpoint.monitorId(),
                    snapshot.monitor().url(),
                    endpoint.path(),
                    endpoint.requestMethod(),
                    endpoint.intervalSeconds(),
                    endpoint.timeoutMs(),
                    endpoint.expectedStatusCode(),
                    endpoint.expectedResponseTimeMs(),
                    endpoint.requestConfig(),
                    Math.max(1L, endpoint.version()),
                    snapshot.monitor().active(),
                    endpoint.active(),
                    snapshot.monitor().updatedAt(),
                    snapshot.monitor().defaultRequestConfig(),
                    endpoint.inheritsMonitorDefaults()
            );

            CheckDueEvent event = new CheckDueEvent(
                    UUID.randomUUID(),
                    endpoint.id(),
                    testedAt,
                    Math.max(1, endpoint.timeoutMs()),
                    Math.max(1L, endpoint.version())
            );

            CompletableFuture<CheckResultEvent> rawFuture;
            try {
                rawFuture = testAllExecutor.execute(event, target);
                if (rawFuture == null) {
                    rawFuture = CompletableFuture.failedFuture(
                            new IllegalStateException("HttpCheckExecutor returned null future"));
                }
            } catch (Exception ex) {
                rawFuture = CompletableFuture.failedFuture(ex);
            }
            rawFutures.add(rawFuture);
            mappedFutures.add(rawFuture.handle((result, ex) -> mapOutcome(endpoint, result, ex, overallTimeoutMs)));
        }

        try {
            CompletableFuture.allOf(mappedFutures.toArray(CompletableFuture[]::new))
                    .get(overallTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            cancelIncompleteFutures(rawFutures);
        } catch (TimeoutException ex) {
            cancelIncompleteFutures(rawFutures);
        } catch (ExecutionException ex) {
            // mappedFutures handle exceptions per endpoint
        }

        long elapsedMs = Math.max(0L, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
        List<MonitorTestAllResponse.EndpointTestResult> results = new ArrayList<>(endpoints.size());
        for (int i = 0; i < endpoints.size(); i++) {
            EndpointSnapshot endpoint = endpoints.get(i);
            CompletableFuture<CheckResultEvent> rawFuture = rawFutures.get(i);
            CompletableFuture<MonitorTestAllResponse.EndpointTestResult> mappedFuture = mappedFutures.get(i);
            if (rawFuture.isCancelled() || !mappedFuture.isDone()) {
                results.add(timeoutOutcome(endpoint, overallTimeoutMs, elapsedMs));
            } else {
                results.add(mappedFuture.getNow(timeoutOutcome(endpoint, overallTimeoutMs, elapsedMs)));
            }
        }

        int totalEndpoints = results.size();
        int passedCount = (int) results.stream()
                .filter(MonitorTestAllResponse.EndpointTestResult::isSuccess)
                .count();
        int failedCount = totalEndpoints - passedCount;

        String outcome = failedCount == 0 ? OUTCOME_SUCCESS : OUTCOME_PARTIAL_FAILURE;
        recordMetrics(outcome, System.nanoTime() - executionStartNanos);

        return new MonitorTestAllResponse(monitorId, testedAt, totalEndpoints, passedCount, failedCount, results);
    }

    private void recordMetrics(String outcome, long elapsedNanos) {
        if (durationTimer != null) {
            durationTimer.record(Math.max(0L, elapsedNanos), TimeUnit.NANOSECONDS);
        }
        Counter counter = executionCounters.get(outcome);
        if (counter != null) {
            counter.increment();
        }
    }

    private TestAllSnapshot loadSnapshot(UUID userId, UUID monitorId, boolean includeInactive) {
        Monitor monitor = monitorRepository.findById(monitorId)
                .orElseThrow(() -> new MonitorNotFoundException("Monitor not found: " + monitorId));
        if (!monitor.getUserId().equals(userId)) {
            throw new MonitorAccessDeniedException("You do not have access to monitor: " + monitorId);
        }

        List<MonitorRequest> allEndpoints = monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(monitorId);
        List<EndpointSnapshot> selected = allEndpoints.stream()
                .filter(endpoint -> includeInactive || endpoint.isActive())
                .map(endpoint -> new EndpointSnapshot(
                        endpoint.getId(),
                        endpoint.getMonitorId(),
                        endpoint.getName(),
                        endpoint.getPath(),
                        endpoint.getRequestMethod(),
                        endpoint.getIntervalSeconds(),
                        endpoint.getTimeoutMs(),
                        endpoint.getExpectedStatusCode(),
                        endpoint.getExpectedResponseTimeMs(),
                        endpoint.getRequestConfig(),
                        endpoint.getVersion(),
                        endpoint.isActive(),
                        endpoint.isInheritsMonitorDefaults()
                ))
                .toList();

        MonitorSnapshot monitorSnapshot = new MonitorSnapshot(
                monitor.getUrl(),
                monitor.isActive(),
                monitor.getUpdatedAt(),
                monitor.getDefaultRequestConfig()
        );
        return new TestAllSnapshot(monitorSnapshot, selected);
    }

    private static TransactionTemplate createReadOnlyTransactionTemplate(PlatformTransactionManager transactionManager) {
        if (transactionManager == null) {
            return null;
        }
        TransactionTemplate template = new TransactionTemplate(transactionManager);
        template.setReadOnly(true);
        return template;
    }

    private static MonitorTestAllResponse.EndpointTestResult mapOutcome(
            EndpointSnapshot endpoint,
            CheckResultEvent result,
            Throwable ex,
            long overallTimeoutMs) {
        List<String> warnings = MonitorRequestService.buildMethodWarnings(endpoint.requestMethod());
        if (ex != null) {
            Throwable cause = unwrapThrowable(ex);
            if (cause instanceof ConfigDecryptionException) {
                return new MonitorTestAllResponse.EndpointTestResult(
                        endpoint.id(),
                        endpoint.name(),
                        endpoint.path(),
                        endpoint.requestMethod(),
                        false,
                        null,
                        0L,
                        "CONFIG_DECRYPT_ERROR",
                        "Failed to decrypt request configuration",
                        warnings
                );
            }
            if (cause instanceof CancellationException) {
                return timeoutOutcome(endpoint, overallTimeoutMs, overallTimeoutMs, warnings);
            }
            return new MonitorTestAllResponse.EndpointTestResult(
                    endpoint.id(),
                    endpoint.name(),
                    endpoint.path(),
                    endpoint.requestMethod(),
                    false,
                    null,
                    0L,
                    "HTTP_ERROR",
                    sanitizeUnexpectedErrorMessage(cause),
                    warnings
            );
        }

        if (result == null) {
            return new MonitorTestAllResponse.EndpointTestResult(
                    endpoint.id(),
                    endpoint.name(),
                    endpoint.path(),
                    endpoint.requestMethod(),
                    false,
                    null,
                    0L,
                    "HTTP_ERROR",
                    "HTTP check returned no result",
                    warnings
            );
        }

        return new MonitorTestAllResponse.EndpointTestResult(
                endpoint.id(),
                endpoint.name(),
                endpoint.path(),
                endpoint.requestMethod(),
                result.isSuccess(),
                result.httpStatusCode(),
                result.responseTimeMs(),
                result.errorType(),
                result.errorMessage(),
                warnings
        );
    }

    private static MonitorTestAllResponse.EndpointTestResult timeoutOutcome(
            EndpointSnapshot endpoint,
            long overallTimeoutMs,
            long responseTimeMs) {
        return timeoutOutcome(
                endpoint,
                overallTimeoutMs,
                responseTimeMs,
                MonitorRequestService.buildMethodWarnings(endpoint.requestMethod())
        );
    }

    private static MonitorTestAllResponse.EndpointTestResult timeoutOutcome(
            EndpointSnapshot endpoint,
            long overallTimeoutMs,
            long responseTimeMs,
            List<String> warnings) {
        return new MonitorTestAllResponse.EndpointTestResult(
                endpoint.id(),
                endpoint.name(),
                endpoint.path(),
                endpoint.requestMethod(),
                false,
                null,
                responseTimeMs,
                "TIMEOUT",
                "Bulk test-all timed out after " + overallTimeoutMs + " ms",
                warnings
        );
    }

    private static void cancelIncompleteFutures(List<CompletableFuture<CheckResultEvent>> futures) {
        for (CompletableFuture<CheckResultEvent> future : futures) {
            if (!future.isDone()) {
                future.cancel(true);
            }
        }
    }

    private static Throwable unwrapThrowable(Throwable throwable) {
        Throwable current = throwable;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static String sanitizeUnexpectedErrorMessage(Throwable cause) {
        if (cause == null || cause.getMessage() == null || cause.getMessage().isBlank()) {
            return "HTTP check execution failed";
        }
        String sanitized = ErrorMessageSanitizer.sanitize(cause.getMessage(), List.of());
        return (sanitized == null || sanitized.isBlank()) ? "HTTP check execution failed" : sanitized;
    }

    private record TestAllSnapshot(
            MonitorSnapshot monitor,
            List<EndpointSnapshot> endpoints
    ) {
    }

    private record MonitorSnapshot(
            String url,
            boolean active,
            Instant updatedAt,
            RequestConfig defaultRequestConfig
    ) {
    }

    private record EndpointSnapshot(
            UUID id,
            UUID monitorId,
            String name,
            String path,
            String requestMethod,
            int intervalSeconds,
            int timeoutMs,
            int expectedStatusCode,
            Integer expectedResponseTimeMs,
            RequestConfig requestConfig,
            long version,
            boolean active,
            boolean inheritsMonitorDefaults
    ) {
    }
}
