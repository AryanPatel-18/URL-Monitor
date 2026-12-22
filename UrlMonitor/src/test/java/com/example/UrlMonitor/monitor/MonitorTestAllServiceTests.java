package com.example.UrlMonitor.monitor;

import com.example.UrlMonitor.worker.HttpCheckExecutor;
import com.example.UrlMonitor.worker.JavaHttpCheckExecutor;
import com.example.UrlMonitor.worker.ResponseAssertionEvaluator;
import com.example.UrlMonitor.worker.SsrfBlockedException;
import com.example.UrlMonitor.worker.SsrfValidator;
import com.example.UrlMonitor.worker.WorkerConfig;
import com.example.UrlMonitor.worker.WorkerProperties;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class MonitorTestAllServiceTests {

    private static final String TEST_KEY_BASE64 = Base64.getEncoder()
            .encodeToString("0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8));
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final Clock FIXED_CLOCK =
            Clock.fixed(Instant.parse("2026-12-03T12:00:00Z"), ZoneOffset.UTC);

    private HttpServer server;
    private ExecutorService serverPool;
    private JavaHttpCheckExecutor executor;

    @AfterEach
    void tearDown() {
        if (executor != null) {
            executor.shutdown();
        }
        if (server != null) {
            server.stop(0);
        }
        if (serverPool != null) {
            serverPool.shutdownNow();
        }
    }

    @Test
    void executesActiveOrAllEndpointsConcurrentlyWithGatedDefaultsAssertionsWarningsAndZeroWrites()
            throws Exception {
        CountDownLatch bothActiveArrived = new CountDownLatch(2);
        Map<String, String> receivedAuthByPath = new ConcurrentHashMap<>();
        Map<String, String> receivedEnvByPath = new ConcurrentHashMap<>();
        AtomicInteger inactiveHits = new AtomicInteger(0);

        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        serverPool = Executors.newCachedThreadPool();
        server.setExecutor(serverPool);

        server.createContext("/inheriting", exchange -> {
            bothActiveArrived.countDown();
            try {
                bothActiveArrived.await(3, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            receivedAuthByPath.put("/inheriting",
                    String.valueOf(exchange.getRequestHeaders().getFirst("Authorization")));
            receivedEnvByPath.put("/inheriting",
                    String.valueOf(exchange.getRequestHeaders().getFirst("X-Env")));
            byte[] resp = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, resp.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(resp);
            }
        });
        server.createContext("/non-inheriting", exchange -> {
            bothActiveArrived.countDown();
            try {
                bothActiveArrived.await(3, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            String auth = exchange.getRequestHeaders().getFirst("Authorization");
            if (auth != null) {
                receivedAuthByPath.put("/non-inheriting", auth);
            }
            String env = exchange.getRequestHeaders().getFirst("X-Env");
            if (env != null) {
                receivedEnvByPath.put("/non-inheriting", env);
            }
            byte[] resp = "{\"ok\":false}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, resp.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(resp);
            }
        });
        server.createContext("/inactive", exchange -> {
            inactiveHits.incrementAndGet();
            exchange.sendResponseHeaders(204, -1);
        });
        server.start();

        int port = server.getAddress().getPort();
        WorkerProperties workerProps = new WorkerProperties();
        workerProps.setAllowedPorts(Set.of(port));
        MonitorProperties monitorProps = new MonitorProperties();

        RequestConfigEncryptor encryptor = new AesGcmRequestConfigEncryptor(1, "1:" + TEST_KEY_BASE64);
        executor = new JavaHttpCheckExecutor(
                workerProps,
                encryptor,
                localLoopbackValidator(port),
                new ResponseAssertionEvaluator(OBJECT_MAPPER),
                null,
                FIXED_CLOCK
        );
        HttpCheckExecutor spyExecutor = spy(executor);

        UUID userId = UUID.randomUUID();
        UUID monitorId = UUID.randomUUID();

        RequestConfig defaultConfig = new RequestConfig(
                1,
                List.of(new RequestConfig.HeaderEntry("X-Env", "default-env", false, null)),
                null,
                new RequestConfig.AuthConfig(
                        RequestConfig.AuthType.BEARER,
                        encryptor.encrypt("monitor-default-token"),
                        null, null, null, null, null
                ),
                null
        );

        Monitor monitor = new Monitor(userId, "Payments API", "http://127.0.0.1:" + port, true);
        monitor.setId(monitorId);
        monitor.setDefaultRequestConfig(defaultConfig);
        monitor.setUpdatedAt(Instant.parse("2026-12-03T11:00:00Z"));

        MonitorRequest inheritingEndpoint = buildEndpoint(
                monitorId,
                "Inheriting Check",
                "/inheriting",
                "GET",
                200,
                3000,
                true,
                true,
                new RequestConfig(
                        1,
                        List.of(new RequestConfig.HeaderEntry("X-Env", "child-env", false, null)),
                        null,
                        null,
                        new RequestConfig.AssertionsConfig(
                                null, null, null,
                                List.of(new RequestConfig.JsonPathAssertion(
                                        "$.ok", RequestConfig.JsonPathOperator.EQUALS, true)))
                )
        );
        MonitorRequest nonInheritingPostEndpoint = buildEndpoint(
                monitorId,
                "Non-Inheriting Mutation",
                "/non-inheriting",
                "POST",
                200,
                3000,
                true,
                false,
                new RequestConfig(
                        1,
                        List.of(),
                        null,
                        null,
                        new RequestConfig.AssertionsConfig(
                                null, null, null,
                                List.of(new RequestConfig.JsonPathAssertion(
                                        "$.ok", RequestConfig.JsonPathOperator.EQUALS, true)))
                )
        );
        MonitorRequest inactiveEndpoint = buildEndpoint(
                monitorId,
                "Paused Endpoint",
                "/inactive",
                "GET",
                204,
                3000,
                false,
                true,
                null
        );

        MonitorRepository monitorRepository = mock(MonitorRepository.class);
        MonitorRequestRepository monitorRequestRepository = mock(MonitorRequestRepository.class);
        when(monitorRepository.findById(monitorId)).thenReturn(Optional.of(monitor));
        when(monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(monitorId))
                .thenReturn(List.of(inheritingEndpoint, nonInheritingPostEndpoint, inactiveEndpoint));

        PlatformTransactionManager txManager = mock(PlatformTransactionManager.class);
        TransactionStatus txStatus = mock(TransactionStatus.class);
        when(txManager.getTransaction(any())).thenReturn(txStatus);
        TransactionTemplate txTemplate = spy(new TransactionTemplate(txManager));

        MonitorTestAllService service = new MonitorTestAllService(
                monitorRepository,
                monitorRequestRepository,
                txTemplate,
                spyExecutor,
                monitorProps,
                FIXED_CLOCK
        );

        // 1. Default includeInactive = false skips inactive endpoint and proves concurrent execution + post-TX execution
        MonitorTestAllResponse activeOnlyResponse = service.testAll(userId, monitorId, false);

        assertThat(txTemplate.isReadOnly()).isTrue();
        InOrder inOrder = inOrder(txManager, spyExecutor);
        inOrder.verify(txManager).commit(txStatus);
        inOrder.verify(spyExecutor, atLeastOnce()).execute(any(), any());

        assertThat(bothActiveArrived.getCount()).isZero();
        assertThat(inactiveHits.get()).isZero();

        assertThat(activeOnlyResponse.monitorId()).isEqualTo(monitorId);
        assertThat(activeOnlyResponse.testedAt()).isEqualTo(FIXED_CLOCK.instant());
        assertThat(activeOnlyResponse.totalEndpoints()).isEqualTo(2);
        assertThat(activeOnlyResponse.passedCount()).isEqualTo(1);
        assertThat(activeOnlyResponse.failedCount()).isEqualTo(1);
        assertThat(activeOnlyResponse.results()).hasSize(2);

        MonitorTestAllResponse.EndpointTestResult first = activeOnlyResponse.results().get(0);
        assertThat(first.monitorRequestId()).isEqualTo(inheritingEndpoint.getId());
        assertThat(first.isSuccess()).isTrue();
        assertThat(first.httpStatusCode()).isEqualTo(200);
        assertThat(first.warnings()).isEmpty();
        assertThat(receivedAuthByPath.get("/inheriting")).isEqualTo("Bearer monitor-default-token");
        assertThat(receivedEnvByPath.get("/inheriting")).isEqualTo("child-env");

        MonitorTestAllResponse.EndpointTestResult second = activeOnlyResponse.results().get(1);
        assertThat(second.monitorRequestId()).isEqualTo(nonInheritingPostEndpoint.getId());
        assertThat(second.isSuccess()).isFalse();
        assertThat(second.errorType()).isEqualTo("ASSERTION_FAILED");
        assertThat(second.warnings()).hasSize(1);
        assertThat(second.warnings().get(0)).contains("POST is non-idempotent");
        assertThat(receivedAuthByPath).doesNotContainKey("/non-inheriting");
        assertThat(receivedEnvByPath).doesNotContainKey("/non-inheriting");

        // Zero repository writes and zero pessimistic locks
        verify(monitorRepository, never()).findByIdForUpdate(any());
        verify(monitorRepository, never()).save(any());
        verify(monitorRequestRepository, never()).save(any());
        verify(monitorRequestRepository, never()).saveAll(any());

        // 2. includeInactive = true runs the paused endpoint too
        MonitorTestAllResponse allResponse = service.testAll(userId, monitorId, true);
        assertThat(allResponse.totalEndpoints()).isEqualTo(3);
        assertThat(allResponse.passedCount()).isEqualTo(2);
        assertThat(allResponse.failedCount()).isEqualTo(1);
        assertThat(inactiveHits.get()).isEqualTo(1);
        assertThat(allResponse.results().get(2).monitorRequestId()).isEqualTo(inactiveEndpoint.getId());
        assertThat(allResponse.results().get(2).isSuccess()).isTrue();
        assertThat(allResponse.results().get(2).httpStatusCode()).isEqualTo(204);
    }

    @Test
    void enforcesOwnershipBlocksSsrfTargetsAndScrubsDefaultAndChildSecrets() {
        WorkerProperties workerProps = new WorkerProperties();
        MonitorProperties monitorProps = new MonitorProperties();
        RequestConfigEncryptor encryptor = new AesGcmRequestConfigEncryptor(1, "1:" + TEST_KEY_BASE64);

        executor = new JavaHttpCheckExecutor(
                workerProps,
                encryptor,
                new SsrfValidator(workerProps),
                new ResponseAssertionEvaluator(OBJECT_MAPPER),
                null,
                FIXED_CLOCK
        );

        UUID ownerId = UUID.randomUUID();
        UUID otherUserId = UUID.randomUUID();
        UUID monitorId = UUID.randomUUID();
        UUID missingMonitorId = UUID.randomUUID();

        Monitor metadataMonitor = new Monitor(ownerId, "Metadata SSRF", "http://169.254.169.254", true);
        metadataMonitor.setId(monitorId);
        metadataMonitor.setDefaultRequestConfig(new RequestConfig(
                1,
                List.of(new RequestConfig.HeaderEntry("X-Default-Secret", null, true,
                        encryptor.encrypt("default-secret-xyz"))),
                null,
                new RequestConfig.AuthConfig(
                        RequestConfig.AuthType.BEARER,
                        encryptor.encrypt("default-bearer-xyz"),
                        null, null, null, null, null
                ),
                null
        ));
        metadataMonitor.setUpdatedAt(FIXED_CLOCK.instant());

        MonitorRequest metadataEndpoint = buildEndpoint(
                monitorId,
                "Metadata Probe",
                "/latest/meta-data/",
                "GET",
                200,
                2000,
                true,
                true,
                new RequestConfig(
                        1,
                        List.of(new RequestConfig.HeaderEntry("X-Child-Secret", null, true,
                                encryptor.encrypt("child-secret-xyz"))),
                        null,
                        null,
                        null
                )
        );

        MonitorRepository monitorRepository = mock(MonitorRepository.class);
        MonitorRequestRepository monitorRequestRepository = mock(MonitorRequestRepository.class);
        when(monitorRepository.findById(missingMonitorId)).thenReturn(Optional.empty());
        when(monitorRepository.findById(monitorId)).thenReturn(Optional.of(metadataMonitor));
        when(monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(monitorId))
                .thenReturn(List.of(metadataEndpoint));

        MonitorTestAllService service = new MonitorTestAllService(
                monitorRepository,
                monitorRequestRepository,
                null,
                executor,
                monitorProps,
                FIXED_CLOCK
        );

        // 404 for missing monitor
        assertThatThrownBy(() -> service.testAll(ownerId, missingMonitorId, false))
                .isInstanceOf(MonitorNotFoundException.class);

        // 403 for non-owner
        assertThatThrownBy(() -> service.testAll(otherUserId, monitorId, false))
                .isInstanceOf(MonitorAccessDeniedException.class);

        // Real SsrfValidator blocks 169.254.169.254
        MonitorTestAllResponse ssrfResponse = service.testAll(ownerId, monitorId, false);
        assertThat(ssrfResponse.totalEndpoints()).isEqualTo(1);
        assertThat(ssrfResponse.failedCount()).isEqualTo(1);
        assertThat(ssrfResponse.results().get(0).isSuccess()).isFalse();
        assertThat(ssrfResponse.results().get(0).errorType()).isEqualTo("SSRF_BLOCKED");

        // Secret scrubbing check when pre-send DNS rebinding check throws message containing default + child secrets
        AtomicBoolean firstLookup = new AtomicBoolean(true);
        SsrfValidator leakingValidator = new SsrfValidator(Set.of(80, 443), InetAddress::getAllByName) {
            @Override
            public ValidatedTarget validateAndResolve(URI uri) {
                if (firstLookup.compareAndSet(true, false)) {
                    return new ValidatedTarget(
                            uri, uri.getHost(), 80, List.of(InetAddress.getLoopbackAddress()));
                }
                throw new SsrfBlockedException(
                        "Rebinding blocked for default-bearer-xyz default-secret-xyz child-secret-xyz");
            }
        };
        JavaHttpCheckExecutor scrubExecutor = new JavaHttpCheckExecutor(
                workerProps,
                encryptor,
                leakingValidator,
                new ResponseAssertionEvaluator(OBJECT_MAPPER),
                null,
                FIXED_CLOCK
        );
        try {
            metadataMonitor.setUrl("http://api.example.com");
            MonitorTestAllService scrubService = new MonitorTestAllService(
                    monitorRepository,
                    monitorRequestRepository,
                    null,
                    scrubExecutor,
                    monitorProps,
                    FIXED_CLOCK
            );
            MonitorTestAllResponse scrubbedResponse = scrubService.testAll(ownerId, monitorId, false);
            assertThat(scrubbedResponse.results().get(0).isSuccess()).isFalse();
            assertThat(scrubbedResponse.results().get(0).errorType()).isEqualTo("SSRF_BLOCKED");
            assertThat(scrubbedResponse.results().get(0).errorMessage())
                    .contains("[REDACTED]")
                    .doesNotContain("default-bearer-xyz")
                    .doesNotContain("default-secret-xyz")
                    .doesNotContain("child-secret-xyz");
        } finally {
            scrubExecutor.shutdown();
        }
        verify(monitorRepository, never()).findByIdForUpdate(any());
        verify(monitorRepository, never()).save(any());
        verify(monitorRequestRepository, never()).save(any());
        verify(monitorRequestRepository, never()).saveAll(any());
    }

    @Test
    void isolatesConfigDecryptionExceptionPerEndpointWithoutFailingHealthySiblings() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/healthy", exchange -> exchange.sendResponseHeaders(200, -1));
        server.start();

        int port = server.getAddress().getPort();
        WorkerProperties workerProps = new WorkerProperties();
        workerProps.setAllowedPorts(Set.of(port));

        RequestConfigEncryptor activeEncryptor = new AesGcmRequestConfigEncryptor(1, "1:" + TEST_KEY_BASE64);
        RequestConfigEncryptor rotatedOutEncryptor = new AesGcmRequestConfigEncryptor(2, "2:" + TEST_KEY_BASE64);

        executor = new JavaHttpCheckExecutor(
                workerProps,
                activeEncryptor,
                localLoopbackValidator(port),
                new ResponseAssertionEvaluator(OBJECT_MAPPER),
                null,
                FIXED_CLOCK
        );

        UUID userId = UUID.randomUUID();
        UUID monitorId = UUID.randomUUID();
        Monitor monitor = new Monitor(userId, "Decrypt Isolation", "http://127.0.0.1:" + port, true);
        monitor.setId(monitorId);
        monitor.setUpdatedAt(FIXED_CLOCK.instant());

        MonitorRequest brokenEndpoint = buildEndpoint(
                monitorId,
                "Broken Key",
                "/healthy",
                "GET",
                200,
                3000,
                true,
                false,
                new RequestConfig(
                        1,
                        List.of(new RequestConfig.HeaderEntry("X-Broken", null, true,
                                rotatedOutEncryptor.encrypt("unreadable-secret"))),
                        null,
                        null,
                        null
                )
        );
        MonitorRequest healthyEndpoint = buildEndpoint(
                monitorId,
                "Healthy Sibling",
                "/healthy",
                "GET",
                200,
                3000,
                true,
                false,
                null
        );

        MonitorRepository monitorRepository = mock(MonitorRepository.class);
        MonitorRequestRepository monitorRequestRepository = mock(MonitorRequestRepository.class);
        when(monitorRepository.findById(monitorId)).thenReturn(Optional.of(monitor));
        when(monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(monitorId))
                .thenReturn(List.of(brokenEndpoint, healthyEndpoint));

        MonitorTestAllService service = new MonitorTestAllService(
                monitorRepository,
                monitorRequestRepository,
                null,
                executor,
                new MonitorProperties(),
                FIXED_CLOCK
        );

        MonitorTestAllResponse response = service.testAll(userId, monitorId, false);
        assertThat(response.totalEndpoints()).isEqualTo(2);
        assertThat(response.passedCount()).isEqualTo(1);
        assertThat(response.failedCount()).isEqualTo(1);

        MonitorTestAllResponse.EndpointTestResult brokenResult = response.results().get(0);
        assertThat(brokenResult.monitorRequestId()).isEqualTo(brokenEndpoint.getId());
        assertThat(brokenResult.isSuccess()).isFalse();
        assertThat(brokenResult.errorType()).isEqualTo("CONFIG_DECRYPT_ERROR");
        assertThat(brokenResult.errorMessage()).isEqualTo("Failed to decrypt request configuration");
        assertThat(brokenResult.errorMessage()).doesNotContain("keyVersion").doesNotContain("unreadable-secret");

        MonitorTestAllResponse.EndpointTestResult healthyResult = response.results().get(1);
        assertThat(healthyResult.monitorRequestId()).isEqualTo(healthyEndpoint.getId());
        assertThat(healthyResult.isSuccess()).isTrue();
        assertThat(healthyResult.httpStatusCode()).isEqualTo(200);
    }

    @Test
    void enforcesOverallTimeoutCancelsHungFuturesAndReleasesSemaphoresForSubsequentCalls() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        serverPool = Executors.newCachedThreadPool();
        server.setExecutor(serverPool);

        server.createContext("/hang", exchange -> {
            try {
                Thread.sleep(2000L);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            try {
                exchange.sendResponseHeaders(200, -1);
            } catch (Exception ignored) {
                // client may already have cancelled/closed connection
            }
        });
        server.createContext("/fast", exchange -> exchange.sendResponseHeaders(200, -1));
        server.start();

        int port = server.getAddress().getPort();
        WorkerProperties baseWorkerProps = new WorkerProperties();
        baseWorkerProps.setAllowedPorts(Set.of(port));
        baseWorkerProps.setMaxRequestTimeoutMs(5000L);

        MonitorProperties monitorProps = new MonitorProperties();
        monitorProps.getTestAll().setMaxConcurrency(4);
        monitorProps.getTestAll().setMaxPerHost(2);
        monitorProps.getTestAll().setOverallTimeoutMs(150L);

        WorkerConfig workerConfig = new WorkerConfig();
        HttpCheckExecutor isolatedBean = workerConfig.testAllHttpCheckExecutor(
                monitorProps,
                baseWorkerProps,
                new AesGcmRequestConfigEncryptor(1, "1:" + TEST_KEY_BASE64),
                localLoopbackValidator(port),
                new ResponseAssertionEvaluator(OBJECT_MAPPER)
        );
        executor = (JavaHttpCheckExecutor) isolatedBean;

        UUID userId = UUID.randomUUID();
        UUID slowMonitorId = UUID.randomUUID();
        Monitor slowMonitor = new Monitor(userId, "Slow Wave Monitor", "http://127.0.0.1:" + port, true);
        slowMonitor.setId(slowMonitorId);
        slowMonitor.setUpdatedAt(FIXED_CLOCK.instant());

        List<MonitorRequest> slowEndpoints = List.of(
                buildEndpoint(slowMonitorId, "Slow 1", "/hang", "GET", 200, 3000, true, false, null),
                buildEndpoint(slowMonitorId, "Slow 2", "/hang", "GET", 200, 3000, true, false, null),
                buildEndpoint(slowMonitorId, "Slow 3", "/hang", "GET", 200, 3000, true, false, null),
                buildEndpoint(slowMonitorId, "Slow 4", "/hang", "GET", 200, 3000, true, false, null)
        );

        UUID fastMonitorId = UUID.randomUUID();
        Monitor fastMonitor = new Monitor(userId, "Fast Follow-Up", "http://127.0.0.1:" + port, true);
        fastMonitor.setId(fastMonitorId);
        fastMonitor.setUpdatedAt(FIXED_CLOCK.instant());

        List<MonitorRequest> fastEndpoints = List.of(
                buildEndpoint(fastMonitorId, "Fast 1", "/fast", "GET", 200, 2000, true, false, null),
                buildEndpoint(fastMonitorId, "Fast 2", "/fast", "GET", 200, 2000, true, false, null),
                buildEndpoint(fastMonitorId, "Fast 3", "/fast", "GET", 200, 2000, true, false, null),
                buildEndpoint(fastMonitorId, "Fast 4", "/fast", "GET", 200, 2000, true, false, null)
        );

        MonitorRepository monitorRepository = mock(MonitorRepository.class);
        MonitorRequestRepository monitorRequestRepository = mock(MonitorRequestRepository.class);
        when(monitorRepository.findById(slowMonitorId)).thenReturn(Optional.of(slowMonitor));
        when(monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(slowMonitorId))
                .thenReturn(slowEndpoints);
        when(monitorRepository.findById(fastMonitorId)).thenReturn(Optional.of(fastMonitor));
        when(monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(fastMonitorId))
                .thenReturn(fastEndpoints);

        MonitorTestAllService service = new MonitorTestAllService(
                monitorRepository,
                monitorRequestRepository,
                null,
                executor,
                monitorProps,
                FIXED_CLOCK
        );

        MonitorTestAllResponse timeoutResponse = service.testAll(userId, slowMonitorId, false);
        assertThat(timeoutResponse.totalEndpoints()).isEqualTo(4);
        assertThat(timeoutResponse.passedCount()).isZero();
        assertThat(timeoutResponse.failedCount()).isEqualTo(4);
        assertThat(timeoutResponse.results()).allSatisfy(item -> {
            assertThat(item.isSuccess()).isFalse();
            assertThat(item.errorType()).isEqualTo("TIMEOUT");
            assertThat(item.errorMessage()).isEqualTo("Bulk test-all timed out after 150 ms");
        });

        // Give overall timeout a comfortable budget for the subsequent 4-endpoint fast batch
        monitorProps.getTestAll().setOverallTimeoutMs(3000L);
        MonitorTestAllResponse followUpResponse = service.testAll(userId, fastMonitorId, false);
        assertThat(followUpResponse.totalEndpoints()).isEqualTo(4);
        assertThat(followUpResponse.passedCount()).isEqualTo(4);
        assertThat(followUpResponse.failedCount()).isZero();
    }

    @Test
    void dispatchesSlowDnsValidationAsynchronouslyWithoutBlockingCallerPastOverallTimeoutMs() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/fast", exchange -> exchange.sendResponseHeaders(200, -1));
        server.start();

        int port = server.getAddress().getPort();
        WorkerProperties baseWorkerProps = new WorkerProperties();
        baseWorkerProps.setAllowedPorts(Set.of(port));

        MonitorProperties monitorProps = new MonitorProperties();
        monitorProps.getTestAll().setMaxConcurrency(4);
        monitorProps.getTestAll().setMaxPerHost(2);
        monitorProps.getTestAll().setOverallTimeoutMs(150L);

        AtomicBoolean blockDns = new AtomicBoolean(true);
        CountDownLatch dnsEntered = new CountDownLatch(3);
        SsrfValidator slowDnsValidator = new SsrfValidator(Set.of(port), InetAddress::getAllByName) {
            @Override
            public ValidatedTarget validateAndResolve(URI uri) {
                if (blockDns.get()) {
                    dnsEntered.countDown();
                    try {
                        Thread.sleep(2000L);
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                        throw new com.example.UrlMonitor.worker.DnsResolutionException("DNS interrupted", ex);
                    }
                }
                return new ValidatedTarget(
                        uri, uri.getHost(), uri.getPort(), List.of(InetAddress.getLoopbackAddress()));
            }
        };

        WorkerConfig workerConfig = new WorkerConfig();
        executor = (JavaHttpCheckExecutor) workerConfig.testAllHttpCheckExecutor(
                monitorProps,
                baseWorkerProps,
                new AesGcmRequestConfigEncryptor(1, "1:" + TEST_KEY_BASE64),
                slowDnsValidator,
                new ResponseAssertionEvaluator(OBJECT_MAPPER)
        );

        UUID userId = UUID.randomUUID();
        UUID monitorId = UUID.randomUUID();
        Monitor monitor = new Monitor(userId, "Slow DNS Monitor", "http://127.0.0.1:" + port, true);
        monitor.setId(monitorId);
        monitor.setUpdatedAt(FIXED_CLOCK.instant());

        List<MonitorRequest> endpoints = List.of(
                buildEndpoint(monitorId, "E1", "/fast", "GET", 200, 3000, true, false, null),
                buildEndpoint(monitorId, "E2", "/fast", "GET", 200, 3000, true, false, null),
                buildEndpoint(monitorId, "E3", "/fast", "GET", 200, 3000, true, false, null)
        );

        MonitorRepository monitorRepository = mock(MonitorRepository.class);
        MonitorRequestRepository monitorRequestRepository = mock(MonitorRequestRepository.class);
        when(monitorRepository.findById(monitorId)).thenReturn(Optional.of(monitor));
        when(monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(monitorId))
                .thenReturn(endpoints);

        MonitorTestAllService service = new MonitorTestAllService(
                monitorRepository,
                monitorRequestRepository,
                null,
                executor,
                monitorProps,
                FIXED_CLOCK
        );

        long startNanos = System.nanoTime();
        MonitorTestAllResponse response = service.testAll(userId, monitorId, false);
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

        // 3 * 2000ms synchronous DNS would take >= 6000ms; async dispatch bounds total wait to ~overallTimeoutMs
        assertThat(elapsedMs).isLessThan(1200L);
        assertThat(dnsEntered.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(response.totalEndpoints()).isEqualTo(3);
        assertThat(response.passedCount()).isZero();
        assertThat(response.failedCount()).isEqualTo(3);
        assertThat(response.results()).allSatisfy(item -> {
            assertThat(item.isSuccess()).isFalse();
            assertThat(item.errorType()).isEqualTo("TIMEOUT");
            assertThat(item.errorMessage()).isEqualTo("Bulk test-all timed out after 150 ms");
        });

        // Follow-up fast execution succeeds cleanly without any leaked permits
        blockDns.set(false);
        monitorProps.getTestAll().setOverallTimeoutMs(3000L);
        MonitorTestAllResponse followUp = service.testAll(userId, monitorId, false);
        assertThat(followUp.totalEndpoints()).isEqualTo(3);
        assertThat(followUp.passedCount()).isEqualTo(3);
        assertThat(followUp.failedCount()).isZero();
    }

    private static MonitorRequest buildEndpoint(
            UUID monitorId,
            String name,
            String path,
            String method,
            int expectedStatusCode,
            int timeoutMs,
            boolean active,
            boolean inheritsMonitorDefaults,
            RequestConfig requestConfig) {
        MonitorRequest endpoint = new MonitorRequest();
        endpoint.setId(UUID.randomUUID());
        endpoint.setMonitorId(monitorId);
        endpoint.setName(name);
        endpoint.setPath(path);
        endpoint.setRequestMethod(method);
        endpoint.setIntervalSeconds(60);
        endpoint.setTimeoutMs(timeoutMs);
        endpoint.setExpectedStatusCode(expectedStatusCode);
        endpoint.setRequestConfig(requestConfig);
        endpoint.setVersion(1L);
        endpoint.setActive(active);
        endpoint.setInheritsMonitorDefaults(inheritsMonitorDefaults);
        return endpoint;
    }

    private static SsrfValidator localLoopbackValidator(int port) {
        return new SsrfValidator(Set.of(port), InetAddress::getAllByName) {
            @Override
            public ValidatedTarget validateAndResolve(URI uri) {
                return new ValidatedTarget(
                        uri,
                        uri.getHost(),
                        uri.getPort(),
                        List.of(InetAddress.getLoopbackAddress())
                );
            }
        };
    }
}
