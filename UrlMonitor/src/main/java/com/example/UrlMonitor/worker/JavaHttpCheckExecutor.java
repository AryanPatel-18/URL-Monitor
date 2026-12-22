package com.example.UrlMonitor.worker;

import com.example.UrlMonitor.common.ErrorMessageSanitizer;
import com.example.UrlMonitor.messaging.CheckDueEvent;
import com.example.UrlMonitor.messaging.CheckResultEvent;
import com.example.UrlMonitor.monitor.DecryptedRequestConfig;
import com.example.UrlMonitor.monitor.MonitorExecutionTarget;
import com.example.UrlMonitor.monitor.RequestConfig;
import com.example.UrlMonitor.monitor.RequestConfigEncryptor;
import com.example.UrlMonitor.monitor.RequestConfigMerger;
import com.example.UrlMonitor.observability.WorkerMetrics;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Primary;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import javax.net.ssl.SSLException;
import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.UnknownHostException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Outbound HTTP check executor backed by JDK {@link HttpClient} with {@link HttpClient.Redirect#NEVER},
 * global &amp; per-host concurrency semaphores, SSRF validation, bounded response body capture,
 * and strict secret redaction (W-1, W-2, W-3, W-7, W-8, W-9).
 */
@Component
@Primary
@Profile("!test")
public class JavaHttpCheckExecutor implements HttpCheckExecutor {

    private static final Logger log = LoggerFactory.getLogger(JavaHttpCheckExecutor.class);

    public static final int MAX_ERROR_TYPE_LENGTH = 50;
    public static final int MAX_ERROR_MESSAGE_LENGTH = ErrorMessageSanitizer.MAX_ERROR_MESSAGE_LENGTH;

    private static final int MIN_LITERAL_SECRET_LENGTH = ErrorMessageSanitizer.MIN_LITERAL_SECRET_LENGTH;

    private static final Set<String> METHODS_WITH_BODY = Set.of("POST", "PUT", "PATCH", "DELETE");

    private final WorkerProperties properties;
    private final RequestConfigEncryptor requestConfigEncryptor;
    private final SsrfValidator ssrfValidator;
    private final ResponseAssertionEvaluator assertionEvaluator;
    private final WorkerMetrics metrics;
    private final Clock clock;
    private final ExecutorService httpExecutor;
    private final ExecutorService permitExecutor;
    private final HttpClient httpClient;
    private final Semaphore globalSemaphore;
    private final ConcurrentHashMap<String, Semaphore> perHostSemaphores = new ConcurrentHashMap<>();

    @Autowired
    public JavaHttpCheckExecutor(
            WorkerProperties properties,
            RequestConfigEncryptor requestConfigEncryptor,
            SsrfValidator ssrfValidator,
            ResponseAssertionEvaluator assertionEvaluator,
            ObjectProvider<WorkerMetrics> metricsProvider) {
        this(
                properties,
                requestConfigEncryptor,
                ssrfValidator,
                assertionEvaluator,
                metricsProvider.getIfAvailable(),
                Clock.systemUTC()
        );
    }

    public JavaHttpCheckExecutor(
            WorkerProperties properties,
            RequestConfigEncryptor requestConfigEncryptor,
            SsrfValidator ssrfValidator,
            ResponseAssertionEvaluator assertionEvaluator,
            WorkerMetrics metrics,
            Clock clock) {
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.requestConfigEncryptor = Objects.requireNonNull(
                requestConfigEncryptor, "requestConfigEncryptor must not be null");
        this.ssrfValidator = Objects.requireNonNull(ssrfValidator, "ssrfValidator must not be null");
        this.assertionEvaluator = Objects.requireNonNull(assertionEvaluator, "assertionEvaluator must not be null");
        this.metrics = metrics;
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.globalSemaphore = new Semaphore(properties.getMaxConcurrency());

        AtomicInteger threadCounter = new AtomicInteger(1);
        int poolThreads = Math.max(4, properties.getMaxConcurrency());
        this.httpExecutor = Executors.newFixedThreadPool(poolThreads, runnable -> {
            Thread thread = new Thread(runnable, "worker-http-" + threadCounter.getAndIncrement());
            thread.setDaemon(true);
            return thread;
        });
        this.permitExecutor = Executors.newThreadPerTaskExecutor(
                Thread.ofVirtual().name("worker-permit-", 1).factory());

        this.httpClient = HttpClient.newBuilder()
                .followRedirects(HttpClient.Redirect.NEVER)
                .connectTimeout(Duration.ofSeconds(10))
                .executor(this.httpExecutor)
                .build();
    }

    @PreDestroy
    public void shutdown() {
        shutdownExecutor(permitExecutor);
        shutdownExecutor(httpExecutor);
    }

    private static void shutdownExecutor(ExecutorService pool) {
        pool.shutdown();
        try {
            if (!pool.awaitTermination(5, TimeUnit.SECONDS)) {
                pool.shutdownNow();
            }
        } catch (InterruptedException ex) {
            pool.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public CompletableFuture<CheckResultEvent> execute(CheckDueEvent event, MonitorExecutionTarget target) {
        Objects.requireNonNull(event, "event must not be null");
        Objects.requireNonNull(target, "target must not be null");

        CompletableFuture<CheckResultEvent> resultFuture = new CompletableFuture<>();
        AtomicReference<CompletableFuture<?>> inFlightSendFuture = new AtomicReference<>();
        AtomicReference<Thread> waiterThread = new AtomicReference<>();
        AtomicBoolean acquisitionFinished = new AtomicBoolean(false);

        CompletableFuture<Void> permitTask = CompletableFuture.runAsync(() -> {
            if (resultFuture.isDone()) {
                return;
            }

            final URI baseTargetUri;
            final SsrfValidator.ValidatedTarget initialValidation;
            waiterThread.set(Thread.currentThread());
            try {
                if (resultFuture.isDone()) {
                    return;
                }
                baseTargetUri = ssrfValidator.assembleTargetUri(target.baseUrl(), target.path());
                initialValidation = ssrfValidator.validateAndResolve(baseTargetUri);
            } catch (SsrfBlockedException ex) {
                if (metrics != null) {
                    metrics.incrementNetworkErrors();
                }
                resultFuture.complete(failureResult(
                        event, 0L, "SSRF_BLOCKED", ex.getMessage(), List.of()));
                return;
            } catch (DnsResolutionException ex) {
                if (metrics != null) {
                    metrics.incrementNetworkErrors();
                }
                resultFuture.complete(failureResult(
                        event, 0L, "DNS_ERROR", ex.getMessage(), List.of()));
                return;
            } catch (Throwable ex) {
                resultFuture.completeExceptionally(unwrapThrowable(ex));
                return;
            } finally {
                waiterThread.set(null);
                Thread.interrupted();
            }

            if (resultFuture.isDone()) {
                return;
            }

            final RequestConfig effectiveConfig;
            try {
                effectiveConfig = RequestConfigMerger.merge(
                        target.defaultRequestConfig(),
                        target.requestConfig(),
                        target.inheritsMonitorDefaults()
                );
            } catch (RuntimeException ex) {
                if (metrics != null) {
                    metrics.incrementNetworkErrors();
                }
                resultFuture.complete(failureResult(
                        event, 0L, "HTTP_ERROR", ex.getMessage(), List.of()));
                return;
            }

            final DecryptedRequestConfig decryptedConfig;
            try {
                decryptedConfig = effectiveConfig != null
                        ? requestConfigEncryptor.decryptForExecution(effectiveConfig)
                        : null;
            } catch (Exception ex) {
                log.warn("Failed to decrypt request_config for monitorRequestId={}", target.id());
                resultFuture.completeExceptionally(
                        new ConfigDecryptionException("Failed to decrypt request_config", ex));
                return;
            }

            List<String> secretsToRedact = collectSecrets(decryptedConfig, baseTargetUri);

            final URI finalUri;
            final HttpRequest httpRequest;
            final int rawTimeoutMs = event.timeoutMs() != null ? event.timeoutMs() : target.timeoutMs();
            final long clampedTimeoutMs = Math.min(properties.getMaxRequestTimeoutMs(), Math.max(1L, rawTimeoutMs));
            final int effectiveTimeoutMs = (int) Math.min(Integer.MAX_VALUE, clampedTimeoutMs);
            try {
                finalUri = appendQueryApiKeyIfConfigured(baseTargetUri, decryptedConfig);
                httpRequest = buildHttpRequest(finalUri, target.requestMethod(), effectiveTimeoutMs, decryptedConfig);
            } catch (Exception ex) {
                if (metrics != null) {
                    metrics.incrementNetworkErrors();
                }
                resultFuture.complete(failureResult(
                        event, 0L, "HTTP_ERROR", ex.getMessage(), secretsToRedact));
                return;
            }

            RequestConfig.AssertionsConfig assertions = effectiveConfig != null
                    ? effectiveConfig.assertions()
                    : null;
            boolean needsBody = assertions != null
                    && (!assertions.bodyContains().isEmpty() || !assertions.jsonPath().isEmpty());

            final PermitLease permits;
            waiterThread.set(Thread.currentThread());
            try {
                if (resultFuture.isDone()) {
                    return;
                }
                permits = acquirePermits(initialValidation.host());
            } catch (Throwable ex) {
                resultFuture.completeExceptionally(unwrapThrowable(ex));
                return;
            } finally {
                acquisitionFinished.set(true);
                waiterThread.set(null);
                Thread.interrupted();
            }

            if (resultFuture.isDone()) {
                permits.release();
                return;
            }

            executeWithPermits(
                    event,
                    target,
                    baseTargetUri,
                    httpRequest,
                    effectiveTimeoutMs,
                    needsBody,
                    assertions,
                    secretsToRedact,
                    permits,
                    resultFuture,
                    inFlightSendFuture
            ).whenComplete((res, ex) -> {
                if (ex != null) {
                    resultFuture.completeExceptionally(unwrapThrowable(ex));
                } else {
                    resultFuture.complete(res);
                }
            });
        }, permitExecutor);

        permitTask.whenComplete((ignored, taskEx) -> {
            if (taskEx != null) {
                resultFuture.completeExceptionally(unwrapThrowable(taskEx));
            }
        });

        resultFuture.whenComplete((res, ex) -> {
            if (resultFuture.isCancelled()) {
                if (!acquisitionFinished.get()) {
                    Thread waiting = waiterThread.get();
                    if (waiting != null) {
                        waiting.interrupt();
                    }
                }
                CompletableFuture<?> sendFuture = inFlightSendFuture.get();
                if (sendFuture != null) {
                    sendFuture.cancel(true);
                }
                permitTask.cancel(true);
            }
        });

        return resultFuture;
    }

    @SuppressWarnings("unchecked")
    private CompletableFuture<CheckResultEvent> executeWithPermits(
            CheckDueEvent event,
            MonitorExecutionTarget target,
            URI baseTargetUri,
            HttpRequest httpRequest,
            int effectiveTimeoutMs,
            boolean needsBody,
            RequestConfig.AssertionsConfig assertions,
            List<String> secretsToRedact,
            PermitLease permits,
            CompletableFuture<CheckResultEvent> resultFuture,
            AtomicReference<CompletableFuture<?>> inFlightSendFuture) {

        try {
            try {
                // Re-validate DNS immediately before outbound send to narrow DNS rebinding window
                ssrfValidator.validateAndResolve(baseTargetUri);
            } catch (SsrfBlockedException ex) {
                permits.release();
                if (metrics != null) {
                    metrics.incrementNetworkErrors();
                }
                return CompletableFuture.completedFuture(failureResult(
                        event, 0L, "SSRF_BLOCKED", ex.getMessage(), secretsToRedact));
            } catch (DnsResolutionException ex) {
                permits.release();
                if (metrics != null) {
                    metrics.incrementNetworkErrors();
                }
                return CompletableFuture.completedFuture(failureResult(
                        event, 0L, "DNS_ERROR", ex.getMessage(), secretsToRedact));
            }

            long startNanos = System.nanoTime();
            HttpResponse.BodyHandler<?> bodyHandler = needsBody
                    ? ResponseAssertionEvaluator.boundedBodyHandler(properties.getMaxResponseBodyBytes())
                    : HttpResponse.BodyHandlers.discarding();

            try {
                CompletableFuture<HttpResponse<Object>> sendFuture =
                        (CompletableFuture<HttpResponse<Object>>) (CompletableFuture<?>)
                                httpClient.sendAsync(httpRequest, bodyHandler);
                inFlightSendFuture.set(sendFuture);
                if (resultFuture.isCancelled()) {
                    sendFuture.cancel(true);
                }
                return sendFuture.handle((response, throwable) -> {
                    try {
                        if (throwable != null) {
                            Throwable cause = unwrapThrowable(throwable);
                            if (cause instanceof java.util.concurrent.CancellationException) {
                                return null;
                            }
                            long durationMs = Math.max(0L,
                                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
                            if (metrics != null) {
                                metrics.recordRequestDurationMs(durationMs);
                            }
                            return classifyFailure(
                                    event, durationMs, effectiveTimeoutMs, cause, secretsToRedact);
                        }

                        long durationMs = Math.max(0L,
                                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
                        if (metrics != null) {
                            metrics.recordRequestDurationMs(durationMs);
                        }

                        int statusCode = response.statusCode();
                        if (metrics != null) {
                            metrics.recordHttpStatus(statusCode);
                        }

                        byte[] bodyBytes = needsBody ? (byte[]) response.body() : null;
                        ResponseAssertionEvaluator.AssertionResult evaluation;
                        try {
                            evaluation = assertionEvaluator.evaluate(
                                    statusCode,
                                    durationMs,
                                    response.headers().map(),
                                    bodyBytes,
                                    target.expectedStatusCode(),
                                    target.expectedResponseTimeMs(),
                                    assertions
                            );
                        } catch (RuntimeException ex) {
                            evaluation = ResponseAssertionEvaluator.AssertionResult.fail(
                                    ResponseAssertionEvaluator.ERROR_ASSERTION_FAILED,
                                    "Assertion evaluation failed"
                            );
                        }

                        return new CheckResultEvent(
                                event.executionId(),
                                event.monitorRequestId(),
                                evaluation.success(),
                                statusCode,
                                durationMs,
                                truncateErrorType(evaluation.errorType()),
                                sanitizeErrorMessage(evaluation.errorMessage(), secretsToRedact),
                                event.scheduledAt(),
                                clock.instant()
                        );
                    } finally {
                        permits.release();
                    }
                });
            } catch (Exception ex) {
                permits.release();
                long durationMs = Math.max(0L, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
                if (metrics != null) {
                    metrics.recordRequestDurationMs(durationMs);
                }
                return CompletableFuture.completedFuture(
                        classifyFailure(event, durationMs, effectiveTimeoutMs, ex, secretsToRedact));
            }
        } catch (Throwable ex) {
            permits.release();
            return CompletableFuture.failedFuture(ex);
        }
    }

    private CheckResultEvent classifyFailure(
            CheckDueEvent event,
            long durationMs,
            int timeoutMs,
            Throwable rawThrowable,
            List<String> secretsToRedact) {
        Throwable cause = unwrapThrowable(rawThrowable);

        if (cause instanceof HttpTimeoutException || cause instanceof SocketTimeoutException) {
            if (metrics != null) {
                metrics.incrementTimeouts();
            }
            return failureResult(
                    event,
                    durationMs,
                    "TIMEOUT",
                    "HTTP request timed out after " + timeoutMs + " ms",
                    secretsToRedact
            );
        }

        if (cause instanceof ResponseTooLargeException) {
            if (metrics != null) {
                metrics.incrementNetworkErrors();
            }
            return failureResult(
                    event,
                    durationMs,
                    "RESPONSE_TOO_LARGE",
                    cause.getMessage(),
                    secretsToRedact
            );
        }

        if (cause instanceof SsrfBlockedException) {
            if (metrics != null) {
                metrics.incrementNetworkErrors();
            }
            return failureResult(event, durationMs, "SSRF_BLOCKED", cause.getMessage(), secretsToRedact);
        }

        if (cause instanceof UnknownHostException || cause instanceof DnsResolutionException) {
            if (metrics != null) {
                metrics.incrementNetworkErrors();
            }
            return failureResult(event, durationMs, "DNS_ERROR", cause.getMessage(), secretsToRedact);
        }

        if (cause instanceof SSLException) {
            if (metrics != null) {
                metrics.incrementNetworkErrors();
            }
            return failureResult(event, durationMs, "TLS_ERROR", cause.getMessage(), secretsToRedact);
        }

        if (cause instanceof ConnectException || cause instanceof IOException) {
            if (metrics != null) {
                metrics.incrementNetworkErrors();
            }
            return failureResult(event, durationMs, "CONNECT_ERROR", cause.getMessage(), secretsToRedact);
        }

        if (metrics != null) {
            metrics.incrementNetworkErrors();
        }
        return failureResult(
                event,
                durationMs,
                "HTTP_ERROR",
                cause.getMessage() != null ? cause.getMessage() : cause.getClass().getSimpleName(),
                secretsToRedact
        );
    }

    private CheckResultEvent failureResult(
            CheckDueEvent event,
            long durationMs,
            String errorType,
            String rawMessage,
            List<String> secretsToRedact) {
        return new CheckResultEvent(
                event.executionId(),
                event.monitorRequestId(),
                false,
                null,
                durationMs,
                truncateErrorType(errorType),
                sanitizeErrorMessage(rawMessage, secretsToRedact),
                event.scheduledAt(),
                clock.instant()
        );
    }

    private HttpRequest buildHttpRequest(
            URI targetUri,
            String rawMethod,
            int timeoutMs,
            DecryptedRequestConfig config) {
        String method = rawMethod == null || rawMethod.isBlank()
                ? "GET"
                : rawMethod.trim().toUpperCase(Locale.ROOT);

        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(targetUri)
                .timeout(Duration.ofMillis(timeoutMs));

        boolean hasContentTypeHeader = false;
        boolean hasAuthorizationHeader = false;
        if (config != null && config.headers() != null) {
            for (DecryptedRequestConfig.DecryptedHeader header : config.headers()) {
                if (header == null || header.name() == null || header.name().isBlank() || header.value() == null) {
                    continue;
                }
                String name = header.name().trim();
                if ("content-type".equalsIgnoreCase(name)) {
                    hasContentTypeHeader = true;
                } else if ("authorization".equalsIgnoreCase(name)) {
                    hasAuthorizationHeader = true;
                }
                builder.header(name, header.value());
            }
        }

        if (config != null && config.auth() != null && config.auth().type() != null) {
            DecryptedRequestConfig.DecryptedAuth auth = config.auth();
            switch (auth.type()) {
                case NONE -> {
                }
                case BEARER -> {
                    if (auth.token() != null && !hasAuthorizationHeader) {
                        builder.header("Authorization", "Bearer " + auth.token());
                    }
                }
                case BASIC -> {
                    if (auth.username() != null && auth.password() != null && !hasAuthorizationHeader) {
                        String credentials = auth.username() + ":" + auth.password();
                        String encoded = Base64.getEncoder().encodeToString(credentials.getBytes(StandardCharsets.UTF_8));
                        builder.header("Authorization", "Basic " + encoded);
                    }
                }
                case API_KEY -> {
                    if (auth.apiKeyIn() != RequestConfig.ApiKeyLocation.QUERY
                            && auth.apiKeyName() != null && !auth.apiKeyName().isBlank()
                            && auth.apiKeyValue() != null) {
                        builder.header(auth.apiKeyName().trim(), auth.apiKeyValue());
                    }
                }
            }
        }

        HttpRequest.BodyPublisher bodyPublisher = HttpRequest.BodyPublishers.noBody();
        if (METHODS_WITH_BODY.contains(method)
                && config != null
                && config.body() != null
                && config.body().content() != null) {
            if (!hasContentTypeHeader && config.body().contentType() != null && !config.body().contentType().isBlank()) {
                builder.header("Content-Type", config.body().contentType().trim());
            }
            bodyPublisher = HttpRequest.BodyPublishers.ofString(config.body().content(), StandardCharsets.UTF_8);
        }

        builder.method(method, bodyPublisher);
        return builder.build();
    }

    private URI appendQueryApiKeyIfConfigured(URI baseUri, DecryptedRequestConfig config) {
        if (config == null || config.auth() == null
                || config.auth().type() != RequestConfig.AuthType.API_KEY
                || config.auth().apiKeyIn() != RequestConfig.ApiKeyLocation.QUERY) {
            return baseUri;
        }
        String keyName = config.auth().apiKeyName();
        String keyValue = config.auth().apiKeyValue();
        if (keyName == null || keyName.isBlank() || keyValue == null) {
            return baseUri;
        }
        String encodedName = URLEncoder.encode(keyName.trim(), StandardCharsets.UTF_8);
        String encodedValue = URLEncoder.encode(keyValue, StandardCharsets.UTF_8);
        String base = baseUri.toString();
        String separator = (baseUri.getRawQuery() != null && !baseUri.getRawQuery().isEmpty()) ? "&" : "?";
        return URI.create(base + separator + encodedName + "=" + encodedValue);
    }

    private PermitLease acquirePermits(String host) {
        Semaphore hostSemaphore = perHostSemaphores.computeIfAbsent(
                host, ignored -> new Semaphore(properties.getMaxPerHost()));
        boolean acquiredGlobal = false;
        boolean acquiredHost = false;
        try {
            globalSemaphore.acquire();
            acquiredGlobal = true;
            hostSemaphore.acquire();
            acquiredHost = true;
            if (metrics != null) {
                metrics.incrementActiveConcurrency();
            }
            return new PermitLease(globalSemaphore, hostSemaphore, metrics);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            if (acquiredHost) {
                hostSemaphore.release();
            }
            if (acquiredGlobal) {
                globalSemaphore.release();
            }
            throw new IllegalStateException("Interrupted while waiting for worker HTTP concurrency permit", ex);
        }
    }

    private static List<String> collectSecrets(DecryptedRequestConfig config, URI baseUri) {
        List<String> secrets = new ArrayList<>();
        if (baseUri != null) {
            addSecretLiteral(secrets, baseUri.getRawQuery());
        }
        if (config == null) {
            return secrets;
        }
        if (config.headers() != null) {
            for (DecryptedRequestConfig.DecryptedHeader header : config.headers()) {
                if (header != null && header.isSecret()) {
                    addSecretLiteral(secrets, header.value());
                }
            }
        }
        if (config.body() != null && config.body().isSecret()) {
            addSecretLiteral(secrets, config.body().content());
        }
        if (config.auth() != null) {
            DecryptedRequestConfig.DecryptedAuth auth = config.auth();
            addSecretLiteral(secrets, auth.token());
            addSecretLiteral(secrets, auth.password());
            if (auth.username() != null && auth.password() != null) {
                String raw = auth.username() + ":" + auth.password();
                addSecretLiteral(secrets, raw);
                addSecretLiteral(secrets, Base64.getEncoder().encodeToString(raw.getBytes(StandardCharsets.UTF_8)));
            }
            addSecretLiteral(secrets, auth.apiKeyValue());
            if (auth.apiKeyValue() != null && !auth.apiKeyValue().isEmpty()) {
                addSecretLiteral(secrets, URLEncoder.encode(auth.apiKeyValue(), StandardCharsets.UTF_8));
            }
        }
        return secrets;
    }

    private static void addSecretLiteral(List<String> list, String value) {
        if (value != null && value.length() >= MIN_LITERAL_SECRET_LENGTH) {
            list.add(value);
        }
    }

    static String sanitizeErrorMessage(String rawMessage, List<String> secretsToRedact) {
        return ErrorMessageSanitizer.sanitize(rawMessage, secretsToRedact);
    }

    static String truncateErrorType(String errorType) {
        if (errorType == null) {
            return null;
        }
        return errorType.length() <= MAX_ERROR_TYPE_LENGTH
                ? errorType
                : errorType.substring(0, MAX_ERROR_TYPE_LENGTH);
    }

    private static Throwable unwrapThrowable(Throwable throwable) {
        Throwable current = throwable;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static final class PermitLease {
        private final Semaphore globalSemaphore;
        private final Semaphore hostSemaphore;
        private final WorkerMetrics metrics;
        private final AtomicBoolean released = new AtomicBoolean(false);

        private PermitLease(Semaphore globalSemaphore, Semaphore hostSemaphore, WorkerMetrics metrics) {
            this.globalSemaphore = globalSemaphore;
            this.hostSemaphore = hostSemaphore;
            this.metrics = metrics;
        }

        private void release() {
            if (released.compareAndSet(false, true)) {
                if (metrics != null) {
                    metrics.decrementActiveConcurrency();
                }
                hostSemaphore.release();
                globalSemaphore.release();
            }
        }
    }
}
