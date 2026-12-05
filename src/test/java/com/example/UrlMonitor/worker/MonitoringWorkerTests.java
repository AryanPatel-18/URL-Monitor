package com.example.UrlMonitor.worker;

import com.example.UrlMonitor.common.ProcessRoleProperties;
import com.example.UrlMonitor.messaging.CheckDueEvent;
import com.example.UrlMonitor.messaging.CheckResultEvent;
import com.example.UrlMonitor.messaging.KafkaTopics;
import com.example.UrlMonitor.monitor.AesGcmRequestConfigEncryptor;
import com.example.UrlMonitor.monitor.MonitorExecutionTarget;
import com.example.UrlMonitor.monitor.MonitorRequestRepository;
import com.example.UrlMonitor.monitor.RequestConfig;
import com.example.UrlMonitor.monitor.RequestConfigEncryptor;
import com.example.UrlMonitor.monitor.RequestConfigInput;
import com.example.UrlMonitor.observability.WorkerMetrics;
import com.sun.net.httpserver.HttpServer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.SendResult;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class MonitoringWorkerTests {

    private static final String TEST_KEY_BASE64 = Base64.getEncoder()
            .encodeToString("0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8));

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private static final class MutableClock extends Clock {
        private Instant current;

        private MutableClock(Instant initial) {
            this.current = initial;
        }

        void advanceSeconds(long seconds) {
            this.current = this.current.plusSeconds(seconds);
        }

        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return current;
        }
    }

    private static MonitorExecutionTarget sampleTarget(
            UUID id,
            String baseUrl,
            String path,
            String method,
            int intervalSeconds,
            int expectedStatusCode,
            Integer expectedResponseTimeMs,
            RequestConfig requestConfig,
            long version,
            boolean monitorActive,
            boolean requestActive) {
        return new MonitorExecutionTarget(
                id,
                UUID.randomUUID(),
                baseUrl,
                path,
                method,
                intervalSeconds,
                5000,
                expectedStatusCode,
                expectedResponseTimeMs,
                requestConfig,
                version,
                monitorActive,
                requestActive,
                Instant.parse("2026-11-30T10:00:00Z")
        );
    }

    @Nested
    class SsrfValidatorTests {

        private final SsrfValidator validator = new SsrfValidator(
                Set.of(80, 443),
                host -> switch (host) {
                    case "api.example.com" -> new InetAddress[]{InetAddress.getByName("93.184.216.34")};
                    case "rebind.example.com" -> new InetAddress[]{
                            InetAddress.getByName("93.184.216.34"),
                            InetAddress.getByName("10.0.0.5")
                    };
                    case "metadata.example.com" -> new InetAddress[]{InetAddress.getByName("169.254.169.254")};
                    case "v6loopback.example.com" -> new InetAddress[]{InetAddress.getByName("::1")};
                    case "v6ula.example.com" -> new InetAddress[]{InetAddress.getByName("fc00::1")};
                    case "v6linklocal.example.com" -> new InetAddress[]{InetAddress.getByName("fe80::1")};
                    case "v4mapped.example.com" -> new InetAddress[]{InetAddress.getByAddress(
                            host, new byte[]{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, (byte) 0xff, (byte) 0xff, 127, 0, 0, 1})};
                    case "nat64.example.com" -> new InetAddress[]{InetAddress.getByName("64:ff9b::10.0.0.1")};
                    case "missing.example.com" -> throw new UnknownHostException(host);
                    case "empty.example.com" -> new InetAddress[0];
                    default -> new InetAddress[]{InetAddress.getByName(host)};
                }
        );

        @Test
        void assemblesTargetUriCleanlyWithoutDoubleSlashesAndPreservesQuery() {
            URI joined = validator.assembleTargetUri("https://api.example.com/v1/", "/health?check=deep&x=1");
            assertThat(joined.toString()).isEqualTo("https://api.example.com/v1/health?check=deep&x=1");

            URI root = validator.assembleTargetUri("https://api.example.com/", "/");
            assertThat(root.toString()).isEqualTo("https://api.example.com/");

            assertThatThrownBy(() -> validator.assembleTargetUri("https://api.example.com", "//evil.com/steal"))
                    .isInstanceOf(SsrfBlockedException.class);
        }

        @Test
        void allowsPublicIpAndStandardPorts() {
            SsrfValidator.ValidatedTarget target80 =
                    validator.validateAndResolve(URI.create("http://api.example.com/health"));
            SsrfValidator.ValidatedTarget target443 =
                    validator.validateAndResolve(URI.create("https://api.example.com:443/health"));

            assertThat(target80.port()).isEqualTo(80);
            assertThat(target443.port()).isEqualTo(443);
            assertThat(target443.resolvedAddresses()).hasSize(1);
        }

        @Test
        void blocksLoopbackPrivateCgnatMetadataAndUnspecifiedIpv4() {
            List<String> blockedUrls = List.of(
                    "http://127.0.0.1/health",
                    "http://127.255.1.1/health",
                    "http://10.0.0.1/health",
                    "http://172.16.0.1/health",
                    "http://172.31.255.254/health",
                    "http://192.168.1.10/health",
                    "http://100.64.0.1/health",
                    "http://100.127.255.254/health",
                    "http://169.254.169.254/latest/meta-data/",
                    "http://0.0.0.0/health",
                    "http://224.0.0.1/health",
                    "http://240.0.0.1/health",
                    "http://198.18.0.1/health"
            );

            for (String url : blockedUrls) {
                assertThatThrownBy(() -> validator.validateAndResolve(URI.create(url)))
                        .as("Expected SSRF block for %s", url)
                        .isInstanceOf(SsrfBlockedException.class);
            }
        }

        @Test
        void blocksIpv6LoopbackUlaLinkLocalMappedNat64AndZones() {
            List<String> blockedUrls = List.of(
                    "http://[::1]/health",
                    "http://v6loopback.example.com/health",
                    "http://v6ula.example.com/health",
                    "http://v6linklocal.example.com/health",
                    "http://v4mapped.example.com/health",
                    "http://nat64.example.com/health",
                    "http://[fe80::1%25eth0]/health"
            );

            for (String url : blockedUrls) {
                assertThatThrownBy(() -> validator.validateAndResolve(URI.create(url)))
                        .as("Expected SSRF block for %s", url)
                        .isInstanceOf(SsrfBlockedException.class);
            }
        }

        @Test
        void blocksInternalHostnamesSchemesPortsUserInfoFragmentsAndMixedDns() {
            List<String> blockedUrls = List.of(
                    "http://localhost/health",
                    "http://service.localhost/health",
                    "http://metadata.google.internal/computeMetadata/v1/",
                    "http://printer.local/status",
                    "http://1.0.0.127.in-addr.arpa/status",
                    "ftp://api.example.com/file",
                    "file:///etc/passwd",
                    "http://api.example.com:8080/health",
                    "http://api.example.com:22/health",
                    "http://api.example.com:6379/health",
                    "https://user:secret@api.example.com/health",
                    "https://api.example.com/health#frag",
                    "https://rebind.example.com/health",
                    "https://metadata.example.com/health",
                    "https://empty.example.com/health"
            );

            for (String url : blockedUrls) {
                assertThatThrownBy(() -> validator.validateAndResolve(URI.create(url)))
                        .as("Expected SSRF block for %s", url)
                        .isInstanceOf(SsrfBlockedException.class);
            }

            assertThatThrownBy(() -> validator.validateAndResolve(URI.create("https://missing.example.com/health")))
                    .isInstanceOf(DnsResolutionException.class);
        }
    }

    @Nested
    class ResponseAssertionEvaluatorTests {

        private final ResponseAssertionEvaluator evaluator = new ResponseAssertionEvaluator(OBJECT_MAPPER);
        private HttpServer server;

        @AfterEach
        void tearDown() {
            if (server != null) {
                server.stop(0);
            }
        }

        @Test
        void needsResponseBodyOnlyWhenBodyOrJsonAssertionsConfigured() {
            MonitorExecutionTarget statusOnly = sampleTarget(
                    UUID.randomUUID(), "https://example.com", "/", "GET", 60, 200, null,
                    new RequestConfig(1, List.of(), null, null,
                            new RequestConfig.AssertionsConfig(List.of(200, 204), null, Map.of("X-Env", "prod"), null)),
                    1L, true, true);
            MonitorExecutionTarget withBody = sampleTarget(
                    UUID.randomUUID(), "https://example.com", "/", "GET", 60, 200, null,
                    new RequestConfig(1, List.of(), null, null,
                            new RequestConfig.AssertionsConfig(null, List.of("UP"), null, null)),
                    1L, true, true);
            MonitorExecutionTarget withJson = sampleTarget(
                    UUID.randomUUID(), "https://example.com", "/", "GET", 60, 200, null,
                    new RequestConfig(1, List.of(), null, null,
                            new RequestConfig.AssertionsConfig(null, null, null,
                                    List.of(new RequestConfig.JsonPathAssertion("$.ok", RequestConfig.JsonPathOperator.EQUALS, true)))),
                    1L, true, true);

            assertThat(evaluator.needsResponseBody(statusOnly)).isFalse();
            assertThat(evaluator.needsResponseBody(withBody)).isTrue();
            assertThat(evaluator.needsResponseBody(withJson)).isTrue();
        }

        @Test
        void evaluatesResponseTimeStatusHeadersBodyAndAllTenJsonPathOperators() {
            byte[] jsonBody = """
                    {
                      "status": "UP",
                      "message": "service healthy",
                      "count": 42,
                      "region": "us-east",
                      "tags": ["alpha", "beta"],
                      "nested": { "items": [ { "score": 99.5, "active": true } ] },
                      "nullable": null
                    }
                    """.getBytes(StandardCharsets.UTF_8);

            RequestConfig.AssertionsConfig allPass = new RequestConfig.AssertionsConfig(
                    List.of(200, 201),
                    List.of("service healthy"),
                    Map.of("X-Service-Mode", "live"),
                    List.of(
                            new RequestConfig.JsonPathAssertion("$.status", RequestConfig.JsonPathOperator.EQUALS, "UP"),
                            new RequestConfig.JsonPathAssertion("$.status", RequestConfig.JsonPathOperator.NOT_EQUALS, "DOWN"),
                            new RequestConfig.JsonPathAssertion("$.message", RequestConfig.JsonPathOperator.CONTAINS, "healthy"),
                            new RequestConfig.JsonPathAssertion("$.tags", RequestConfig.JsonPathOperator.CONTAINS, "beta"),
                            new RequestConfig.JsonPathAssertion("$.nested.items[0].active", RequestConfig.JsonPathOperator.EXISTS, null),
                            new RequestConfig.JsonPathAssertion("$.missing", RequestConfig.JsonPathOperator.NOT_EXISTS, null),
                            new RequestConfig.JsonPathAssertion("$.nullable", RequestConfig.JsonPathOperator.NOT_EXISTS, null),
                            new RequestConfig.JsonPathAssertion("$.count", RequestConfig.JsonPathOperator.GT, 40),
                            new RequestConfig.JsonPathAssertion("$.count", RequestConfig.JsonPathOperator.GTE, 42),
                            new RequestConfig.JsonPathAssertion("$.nested.items[0].score", RequestConfig.JsonPathOperator.LT, 100),
                            new RequestConfig.JsonPathAssertion("$.count", RequestConfig.JsonPathOperator.LTE, 42),
                            new RequestConfig.JsonPathAssertion("$.region", RequestConfig.JsonPathOperator.IN, List.of("us-east", "eu-west"))
                    )
            );

            ResponseAssertionEvaluator.AssertionResult ok = evaluator.evaluate(
                    201,
                    120L,
                    Map.of("x-service-mode", List.of("live")),
                    jsonBody,
                    200,
                    500,
                    allPass
            );
            assertThat(ok.success()).isTrue();
            assertThat(ok.errorType()).isNull();

            ResponseAssertionEvaluator.AssertionResult slow = evaluator.evaluate(
                    200, 501L, Map.of(), jsonBody, 200, 500, null);
            assertThat(slow.success()).isFalse();
            assertThat(slow.errorType()).isEqualTo("RESPONSE_TIME_EXCEEDED");

            ResponseAssertionEvaluator.AssertionResult wrongStatus = evaluator.evaluate(
                    503, 50L, Map.of(), jsonBody, 200, 500, null);
            assertThat(wrongStatus.success()).isFalse();
            assertThat(wrongStatus.errorType()).isEqualTo("STATUS_MISMATCH");

            ResponseAssertionEvaluator.AssertionResult badHeader = evaluator.evaluate(
                    200, 50L, Map.of("X-Service-Mode", List.of("staging")), jsonBody, 200, 500, allPass);
            assertThat(badHeader.success()).isFalse();
            assertThat(badHeader.errorType()).isEqualTo("ASSERTION_FAILED");

            ResponseAssertionEvaluator.AssertionResult badJson = evaluator.evaluate(
                    200, 50L, Map.of(), "{\"count\": 5}".getBytes(StandardCharsets.UTF_8), 200, 500,
                    new RequestConfig.AssertionsConfig(null, null, null,
                            List.of(new RequestConfig.JsonPathAssertion("$.count", RequestConfig.JsonPathOperator.GT, 10))));
            assertThat(badJson.success()).isFalse();
            assertThat(badJson.errorType()).isEqualTo("ASSERTION_FAILED");
        }

        @Test
        void boundedBodyHandlerRejectsResponsesExceedingOneMegabyteCap() throws Exception {
            int oneMb = 1_048_576;
            byte[] oversizedPayload = new byte[oneMb + 256];
            for (int i = 0; i < oversizedPayload.length; i++) {
                oversizedPayload[i] = 'a';
            }

            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/chunked-big", exchange -> {
                // Chunked transfer (0 => unknown Content-Length) to exercise streaming cap
                exchange.sendResponseHeaders(200, 0);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(oversizedPayload);
                }
            });
            server.createContext("/content-length-big", exchange -> {
                exchange.sendResponseHeaders(200, oversizedPayload.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(oversizedPayload);
                }
            });
            server.start();

            HttpClient client = HttpClient.newHttpClient();
            int port = server.getAddress().getPort();

            HttpRequest chunkedReq = HttpRequest.newBuilder(
                    URI.create("http://127.0.0.1:" + port + "/chunked-big")).GET().build();
            assertThatThrownBy(() -> client.send(chunkedReq, ResponseAssertionEvaluator.boundedBodyHandler(oneMb)))
                    .hasCauseInstanceOf(ResponseTooLargeException.class);

            HttpRequest clReq = HttpRequest.newBuilder(
                    URI.create("http://127.0.0.1:" + port + "/content-length-big")).GET().build();
            assertThatThrownBy(() -> client.send(clReq, ResponseAssertionEvaluator.boundedBodyHandler(oneMb)))
                    .hasCauseInstanceOf(ResponseTooLargeException.class);
        }

        @Test
        void handlesContainerJsonNodesScalarTypesAndMultiValueHeadersSafely() {
            byte[] jsonBody = """
                    {
                      "obj": { "nested": true },
                      "arr": [ "alpha", { "k": "v" }, 42 ],
                      "flag": true,
                      "num": 42,
                      "str": "hello"
                    }
                    """.getBytes(StandardCharsets.UTF_8);

            // Scalar NUMERIC, BOOLEAN, STRING and container NOT_EQUALS / EXISTS / array CONTAINS pass
            RequestConfig.AssertionsConfig validContainerAndScalars = new RequestConfig.AssertionsConfig(
                    null,
                    null,
                    Map.of("X-Tags", "green"),
                    List.of(
                            new RequestConfig.JsonPathAssertion("$.num", RequestConfig.JsonPathOperator.EQUALS, 42),
                            new RequestConfig.JsonPathAssertion("$.flag", RequestConfig.JsonPathOperator.EQUALS, true),
                            new RequestConfig.JsonPathAssertion("$.str", RequestConfig.JsonPathOperator.EQUALS, "hello"),
                            new RequestConfig.JsonPathAssertion("$.obj", RequestConfig.JsonPathOperator.NOT_EQUALS, "ok"),
                            new RequestConfig.JsonPathAssertion("$.arr", RequestConfig.JsonPathOperator.NOT_EQUALS, "alpha"),
                            new RequestConfig.JsonPathAssertion("$.arr", RequestConfig.JsonPathOperator.CONTAINS, "alpha"),
                            new RequestConfig.JsonPathAssertion("$.obj", RequestConfig.JsonPathOperator.EXISTS, null),
                            new RequestConfig.JsonPathAssertion("$.arr", RequestConfig.JsonPathOperator.EXISTS, null)
                    )
            );
            ResponseAssertionEvaluator.AssertionResult ok = evaluator.evaluate(
                    200, 10L, Map.of("x-tags", List.of("blue", "green")), jsonBody, 200, 500, validContainerAndScalars);
            assertThat(ok.success()).isTrue();

            // Multi-value header mismatch -> ASSERTION_FAILED
            ResponseAssertionEvaluator.AssertionResult headerFail = evaluator.evaluate(
                    200, 10L, Map.of("X-Tags", List.of("blue", "green")), jsonBody, 200, 500,
                    new RequestConfig.AssertionsConfig(null, null, Map.of("X-Tags", "red"), null));
            assertThat(headerFail.success()).isFalse();
            assertThat(headerFail.errorType()).isEqualTo("ASSERTION_FAILED");

            // Container EQUALS / IN / CONTAINS / NOT_EXISTS must return ASSERTION_FAILED without throwing JsonNodeException
            List<RequestConfig.JsonPathAssertion> failingContainerAssertions = List.of(
                    new RequestConfig.JsonPathAssertion("$.obj", RequestConfig.JsonPathOperator.EQUALS, "ok"),
                    new RequestConfig.JsonPathAssertion("$.arr", RequestConfig.JsonPathOperator.EQUALS, "alpha"),
                    new RequestConfig.JsonPathAssertion("$.obj", RequestConfig.JsonPathOperator.IN, List.of("ok", "nope")),
                    new RequestConfig.JsonPathAssertion("$.arr", RequestConfig.JsonPathOperator.IN, List.of("ok", "nope")),
                    new RequestConfig.JsonPathAssertion("$.arr", RequestConfig.JsonPathOperator.CONTAINS, "missing"),
                    new RequestConfig.JsonPathAssertion("$.obj", RequestConfig.JsonPathOperator.CONTAINS, "nested"),
                    new RequestConfig.JsonPathAssertion("$.obj", RequestConfig.JsonPathOperator.NOT_EXISTS, null),
                    new RequestConfig.JsonPathAssertion("$.arr", RequestConfig.JsonPathOperator.NOT_EXISTS, null)
            );
            for (RequestConfig.JsonPathAssertion assertion : failingContainerAssertions) {
                ResponseAssertionEvaluator.AssertionResult result = evaluator.evaluate(
                        200, 10L, Map.of(), jsonBody, 200, 500,
                        new RequestConfig.AssertionsConfig(null, null, null, List.of(assertion)));
                assertThat(result.success()).as("Expected failure for %s %s", assertion.path(), assertion.op()).isFalse();
                assertThat(result.errorType()).isEqualTo("ASSERTION_FAILED");
            }
        }
    }

    @Nested
    class WorkerConfigCacheTests {

        @Test
        void supportsHitMissTtlExpiryVersionInvalidationAndDbErrorPropagation() {
            MutableClock clock = new MutableClock(Instant.parse("2026-11-30T10:00:00Z"));
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            WorkerMetrics metrics = new WorkerMetrics(registry);
            MonitorRequestRepository repository = mock(MonitorRequestRepository.class);

            WorkerConfigCache cache = new WorkerConfigCache(repository, 20L, 2, metrics, clock);

            UUID id1 = UUID.randomUUID();
            UUID id2 = UUID.randomUUID();
            UUID id3 = UUID.randomUUID();
            MonitorExecutionTarget v1 = sampleTarget(id1, "https://example.com", "/v1", "GET", 60, 200, null, null, 1L, true, true);
            MonitorExecutionTarget v2 = sampleTarget(id1, "https://example.com", "/v2", "GET", 60, 200, null, null, 2L, true, true);

            when(repository.findExecutionTargetById(id1)).thenReturn(Optional.of(v1));
            assertThat(cache.getTarget(id1, 1L)).contains(v1);
            assertThat(cache.getTarget(id1, 1L)).contains(v1);
            verify(repository, times(1)).findExecutionTargetById(id1);

            // Advance 20s -> TTL expired
            clock.advanceSeconds(20L);
            assertThat(cache.getTarget(id1, 1L)).contains(v1);
            verify(repository, times(2)).findExecutionTargetById(id1);

            // Immediate invalidation when incoming version > cached version
            when(repository.findExecutionTargetById(id1)).thenReturn(Optional.of(v2));
            assertThat(cache.getTarget(id1, 2L)).contains(v2);
            verify(repository, times(3)).findExecutionTargetById(id1);

            // Max entries bound
            when(repository.findExecutionTargetById(id2)).thenReturn(Optional.of(
                    sampleTarget(id2, "https://example.com", "/2", "GET", 60, 200, null, null, 1L, true, true)));
            when(repository.findExecutionTargetById(id3)).thenReturn(Optional.of(
                    sampleTarget(id3, "https://example.com", "/3", "GET", 60, 200, null, null, 1L, true, true)));
            cache.getTarget(id2, 1L);
            cache.getTarget(id3, 1L);
            assertThat(cache.size()).isLessThanOrEqualTo(2);

            // Missing row returns empty and removes cached entry
            when(repository.findExecutionTargetById(id3)).thenReturn(Optional.empty());
            cache.invalidate(id3);
            assertThat(cache.getTarget(id3, 1L)).isEmpty();

            // Transient DB exception must propagate, not be swallowed
            UUID failingId = UUID.randomUUID();
            when(repository.findExecutionTargetById(failingId))
                    .thenThrow(new IllegalStateException("PostgreSQL connection refused"));
            assertThatThrownBy(() -> cache.getTarget(failingId, 1L))
                    .isInstanceOf(IllegalStateException.class);
        }

        @Test
        void concurrentRefreshAndInvalidationNeverOverwriteNewerVersionAndHonorMaxEntries() throws Exception {
            MutableClock clock = new MutableClock(Instant.parse("2026-11-30T10:00:00Z"));
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            WorkerMetrics metrics = new WorkerMetrics(registry);
            MonitorRequestRepository repository = mock(MonitorRequestRepository.class);
            WorkerConfigCache cache = new WorkerConfigCache(repository, 20L, 3, metrics, clock);

            UUID raceVersionId = UUID.randomUUID();
            MonitorExecutionTarget v1 = sampleTarget(
                    raceVersionId, "https://example.com", "/v1", "GET", 60, 200, null, null, 1L, true, true);
            MonitorExecutionTarget v2 = sampleTarget(
                    raceVersionId, "https://example.com", "/v2", "GET", 60, 200, null, null, 2L, true, true);

            CountDownLatch v1EnteredDb = new CountDownLatch(1);
            CountDownLatch allowV1Return = new CountDownLatch(1);
            AtomicInteger versionCalls = new AtomicInteger(0);
            when(repository.findExecutionTargetById(raceVersionId)).thenAnswer(inv -> {
                if (versionCalls.incrementAndGet() == 1) {
                    v1EnteredDb.countDown();
                    assertThat(allowV1Return.await(5, TimeUnit.SECONDS)).isTrue();
                    return Optional.of(v1);
                }
                return Optional.of(v2);
            });

            ExecutorService pool = Executors.newFixedThreadPool(8);
            try {
                Future<Optional<MonitorExecutionTarget>> slowReader = pool.submit(() -> cache.getTarget(raceVersionId, 1L));
                assertThat(v1EnteredDb.await(5, TimeUnit.SECONDS)).isTrue();

                // Newer thread caches v2 while slow thread is still holding v1
                assertThat(cache.getTarget(raceVersionId, 2L)).contains(v2);

                allowV1Return.countDown();
                slowReader.get(5, TimeUnit.SECONDS);

                // Cache must still retain v2, never regressed to v1
                assertThat(cache.getTarget(raceVersionId, 1L)).contains(v2);
                verify(repository, times(2)).findExecutionTargetById(raceVersionId);

                // Race against explicit invalidate(): stale snapshot started before invalidate() must not poison cache
                UUID raceInvalidateId = UUID.randomUUID();
                MonitorExecutionTarget oldTarget = sampleTarget(
                        raceInvalidateId, "https://old.example.com", "/old", "GET", 60, 200, null, null, 1L, true, true);
                MonitorExecutionTarget newTarget = sampleTarget(
                        raceInvalidateId, "https://new.example.com", "/new", "GET", 60, 200, null, null, 1L, true, true);
                CountDownLatch invEnteredDb = new CountDownLatch(1);
                CountDownLatch allowInvReturn = new CountDownLatch(1);
                AtomicInteger invCalls = new AtomicInteger(0);
                when(repository.findExecutionTargetById(raceInvalidateId)).thenAnswer(inv -> {
                    if (invCalls.incrementAndGet() == 1) {
                        invEnteredDb.countDown();
                        assertThat(allowInvReturn.await(5, TimeUnit.SECONDS)).isTrue();
                        return Optional.of(oldTarget);
                    }
                    return Optional.of(newTarget);
                });

                Future<Optional<MonitorExecutionTarget>> preInvReader = pool.submit(() -> cache.getTarget(raceInvalidateId, 1L));
                assertThat(invEnteredDb.await(5, TimeUnit.SECONDS)).isTrue();
                cache.invalidate(raceInvalidateId);
                allowInvReturn.countDown();
                preInvReader.get(5, TimeUnit.SECONDS);

                // Subsequent lookup must re-query DB for newTarget instead of hitting stale oldTarget
                assertThat(cache.getTarget(raceInvalidateId, 1L)).contains(newTarget);
                verify(repository, times(2)).findExecutionTargetById(raceInvalidateId);

                // Concurrent misses across many keys must respect maxEntries = 3
                List<UUID> keys = new ArrayList<>();
                for (int i = 0; i < 24; i++) {
                    UUID key = UUID.randomUUID();
                    keys.add(key);
                    when(repository.findExecutionTargetById(key)).thenReturn(Optional.of(
                            sampleTarget(key, "https://example.com", "/" + i, "GET", 60, 200, null, null, 1L, true, true)));
                }
                List<Future<?>> loadFutures = new ArrayList<>();
                for (UUID key : keys) {
                    loadFutures.add(pool.submit(() -> {
                        assertThat(cache.getTarget(key, 1L)).isPresent();
                        assertThat(cache.size()).isLessThanOrEqualTo(3);
                    }));
                }
                for (Future<?> f : loadFutures) {
                    f.get(5, TimeUnit.SECONDS);
                }
                assertThat(cache.size()).isLessThanOrEqualTo(3);
            } finally {
                pool.shutdownNow();
            }
        }
    }

    @Nested
    class JavaHttpCheckExecutorTests {

        private HttpServer server;
        private JavaHttpCheckExecutor executor;

        @AfterEach
        void tearDown() {
            if (executor != null) {
                executor.shutdown();
            }
            if (server != null) {
                server.stop(0);
            }
        }

        @Test
        void executesGetPostWithEncryptedAuthSecretsAndNeverFollowsRedirectsOrLeaksSecrets() throws Exception {
            AtomicReference<String> receivedAuth = new AtomicReference<>();
            AtomicReference<String> receivedSecretHeader = new AtomicReference<>();
            AtomicReference<String> receivedBody = new AtomicReference<>();
            AtomicReference<String> receivedQuery = new AtomicReference<>();
            AtomicInteger redirectHits = new AtomicInteger();

            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/bearer", exchange -> {
                receivedAuth.set(exchange.getRequestHeaders().getFirst("Authorization"));
                byte[] resp = "{\"status\":\"UP\"}".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, resp.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(resp);
                }
            });
            server.createContext("/post-basic", exchange -> {
                receivedAuth.set(exchange.getRequestHeaders().getFirst("Authorization"));
                receivedSecretHeader.set(exchange.getRequestHeaders().getFirst("X-Custom-Secret"));
                receivedBody.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
                byte[] resp = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(201, resp.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(resp);
                }
            });
            server.createContext("/query-key", exchange -> {
                receivedQuery.set(exchange.getRequestURI().getRawQuery());
                exchange.sendResponseHeaders(500, -1);
            });
            server.createContext("/redirect", exchange -> {
                redirectHits.incrementAndGet();
                exchange.getResponseHeaders().add("Location", "/bearer");
                exchange.sendResponseHeaders(302, -1);
            });
            server.createContext("/slow", exchange -> {
                try {
                    Thread.sleep(500L);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
                exchange.sendResponseHeaders(200, -1);
            });
            server.start();

            int port = server.getAddress().getPort();
            WorkerProperties props = new WorkerProperties();
            props.setAllowedPorts(Set.of(port));
            props.setMaxResponseBodyBytes(1_048_576);

            // Test-only validator allowing 127.0.0.1:<ephemeralPort> for live local JDK HttpServer
            SsrfValidator localServerValidator = new SsrfValidator(Set.of(port), InetAddress::getAllByName) {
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

            RequestConfigEncryptor encryptor = new AesGcmRequestConfigEncryptor(1, "1:" + TEST_KEY_BASE64);
            SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
            WorkerMetrics metrics = new WorkerMetrics(meterRegistry);
            MutableClock clock = new MutableClock(Instant.parse("2026-11-30T11:00:00Z"));
            executor = new JavaHttpCheckExecutor(
                    props,
                    encryptor,
                    localServerValidator,
                    new ResponseAssertionEvaluator(OBJECT_MAPPER),
                    metrics,
                    clock
            );

            String baseUrl = "http://127.0.0.1:" + port;

            // 1. GET with BEARER auth
            RequestConfig bearerConfig = encryptor.encryptForStorage(new RequestConfigInput(
                    1,
                    null,
                    null,
                    new RequestConfigInput.AuthInput(
                            RequestConfig.AuthType.BEARER, "top-secret-bearer-token", null, null, null, null, null),
                    new RequestConfig.AssertionsConfig(null, null, null,
                            List.of(new RequestConfig.JsonPathAssertion("$.status", RequestConfig.JsonPathOperator.EQUALS, "UP")))
            ));
            CheckDueEvent bearerEvent = new CheckDueEvent(
                    UUID.randomUUID(), UUID.randomUUID(), clock.instant(), 3000, 1L);
            CheckResultEvent bearerRes = executor.execute(bearerEvent, sampleTarget(
                    bearerEvent.monitorRequestId(), baseUrl, "/bearer", "GET", 60, 200, null, bearerConfig, 1L, true, true))
                    .get(5, TimeUnit.SECONDS);

            assertThat(bearerRes.isSuccess()).isTrue();
            assertThat(bearerRes.httpStatusCode()).isEqualTo(200);
            assertThat(receivedAuth.get()).isEqualTo("Bearer top-secret-bearer-token");

            // 2. POST with BASIC auth, secret header, and secret body
            RequestConfig postConfig = encryptor.encryptForStorage(new RequestConfigInput(
                    1,
                    List.of(new RequestConfigInput.HeaderInput("X-Custom-Secret", "header-secret-99", true)),
                    new RequestConfigInput.BodyInput("application/json", "{\"secret\":\"body-secret\"}", true),
                    new RequestConfigInput.AuthInput(
                            RequestConfig.AuthType.BASIC, null, "svcuser", "svcpass-secret", null, null, null),
                    new RequestConfig.AssertionsConfig(List.of(201), null, null, null)
            ));
            CheckDueEvent postEvent = new CheckDueEvent(
                    UUID.randomUUID(), UUID.randomUUID(), clock.instant(), 3000, 1L);
            CheckResultEvent postRes = executor.execute(postEvent, sampleTarget(
                    postEvent.monitorRequestId(), baseUrl, "/post-basic", "POST", 60, 200, null, postConfig, 1L, true, true))
                    .get(5, TimeUnit.SECONDS);

            assertThat(postRes.isSuccess()).isTrue();
            assertThat(postRes.httpStatusCode()).isEqualTo(201);
            assertThat(receivedAuth.get()).isEqualTo("Basic " + Base64.getEncoder()
                    .encodeToString("svcuser:svcpass-secret".getBytes(StandardCharsets.UTF_8)));
            assertThat(receivedSecretHeader.get()).isEqualTo("header-secret-99");
            assertThat(receivedBody.get()).isEqualTo("{\"secret\":\"body-secret\"}");

            // 3. API_KEY in QUERY
            RequestConfig queryKeyConfig = encryptor.encryptForStorage(new RequestConfigInput(
                    1,
                    null,
                    null,
                    new RequestConfigInput.AuthInput(
                            RequestConfig.AuthType.API_KEY, null, null, null,
                            "api_key", RequestConfig.ApiKeyLocation.QUERY, "super-query-secret"),
                    null
            ));
            CheckDueEvent queryEvent = new CheckDueEvent(
                    UUID.randomUUID(), UUID.randomUUID(), clock.instant(), 3000, 1L);
            CheckResultEvent queryRes = executor.execute(queryEvent, sampleTarget(
                    queryEvent.monitorRequestId(), baseUrl, "/query-key", "GET", 60, 200, null, queryKeyConfig, 1L, true, true))
                    .get(5, TimeUnit.SECONDS);

            assertThat(receivedQuery.get()).contains("api_key=super-query-secret");
            assertThat(queryRes.isSuccess()).isFalse();
            assertThat(queryRes.errorType()).isEqualTo("STATUS_MISMATCH");
            assertThat(queryRes.errorMessage()).doesNotContain("super-query-secret");

            // 4. Redirect 302 NEVER followed
            CheckDueEvent redirectEvent = new CheckDueEvent(
                    UUID.randomUUID(), UUID.randomUUID(), clock.instant(), 3000, 1L);
            CheckResultEvent redirectRes = executor.execute(redirectEvent, sampleTarget(
                    redirectEvent.monitorRequestId(), baseUrl, "/redirect", "GET", 60, 200, null, null, 1L, true, true))
                    .get(5, TimeUnit.SECONDS);

            assertThat(redirectRes.isSuccess()).isFalse();
            assertThat(redirectRes.httpStatusCode()).isEqualTo(302);
            assertThat(redirectRes.errorType()).isEqualTo("STATUS_MISMATCH");
            assertThat(redirectHits.get()).isEqualTo(1);

            // 5. Timeout classification
            CheckDueEvent timeoutEvent = new CheckDueEvent(
                    UUID.randomUUID(), UUID.randomUUID(), clock.instant(), 80, 1L);
            CheckResultEvent timeoutRes = executor.execute(timeoutEvent, sampleTarget(
                    timeoutEvent.monitorRequestId(), baseUrl, "/slow", "GET", 60, 200, null, null, 1L, true, true))
                    .get(5, TimeUnit.SECONDS);

            assertThat(timeoutRes.isSuccess()).isFalse();
            assertThat(timeoutRes.errorType()).isEqualTo("TIMEOUT");
            assertThat(meterRegistry.get("monitor.urls.worker.timeouts").counter().count()).isEqualTo(1.0);

            // 6. Secret redaction helper check
            String redacted = JavaHttpCheckExecutor.sanitizeErrorMessage(
                    "Failed calling https://api.example.com/v1?api_key=super-query-secret with token top-secret-bearer-token\nnewline",
                    List.of("top-secret-bearer-token", "super-query-secret")
            );
            assertThat(redacted).doesNotContain("super-query-secret");
            assertThat(redacted).doesNotContain("top-secret-bearer-token");
            assertThat(redacted).doesNotContain("\n");
            assertThat(redacted.length()).isLessThanOrEqualTo(JavaHttpCheckExecutor.MAX_ERROR_MESSAGE_LENGTH);

            // 7. Decryption failure propagates ConfigDecryptionException
            RequestConfig wrongKeyConfig = new AesGcmRequestConfigEncryptor(2, "2:" + TEST_KEY_BASE64)
                    .encryptForStorage(new RequestConfigInput(
                            1, null, null,
                            new RequestConfigInput.AuthInput(
                                    RequestConfig.AuthType.BEARER, "secret", null, null, null, null, null),
                            null));
            assertThatThrownBy(() -> executor.execute(bearerEvent, sampleTarget(
                    bearerEvent.monitorRequestId(), baseUrl, "/bearer", "GET", 60, 200, null, wrongKeyConfig, 1L, true, true))
                    .get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(ConfigDecryptionException.class);
        }

        @Test
        void realSsrfValidatorBlocksLoopbackInsideExecutorWithoutNetworkCall() throws Exception {
            WorkerProperties props = new WorkerProperties();
            RequestConfigEncryptor encryptor = new AesGcmRequestConfigEncryptor(1, "1:" + TEST_KEY_BASE64);
            SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
            WorkerMetrics metrics = new WorkerMetrics(meterRegistry);
            executor = new JavaHttpCheckExecutor(
                    props,
                    encryptor,
                    new SsrfValidator(props),
                    new ResponseAssertionEvaluator(OBJECT_MAPPER),
                    metrics,
                    Clock.systemUTC()
            );

            CheckDueEvent event = new CheckDueEvent(
                    UUID.randomUUID(), UUID.randomUUID(), Instant.now(), 1000, 1L);
            CheckResultEvent result = executor.execute(event, sampleTarget(
                    event.monitorRequestId(), "http://169.254.169.254", "/latest/meta-data/",
                    "GET", 60, 200, null, null, 1L, true, true))
                    .get(5, TimeUnit.SECONDS);

            assertThat(result.isSuccess()).isFalse();
            assertThat(result.errorType()).isEqualTo("SSRF_BLOCKED");
            assertThat(meterRegistry.get("monitor.urls.worker.network.errors").counter().count()).isEqualTo(1.0);
        }

        @Test
        void enforcesPerHostConcurrencyCapResponseSizeCapAndDnsRebindingDefense() throws Exception {
            AtomicInteger currentInFlight = new AtomicInteger(0);
            AtomicInteger maxObservedInFlight = new AtomicInteger(0);
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/concurrency", exchange -> {
                int active = currentInFlight.incrementAndGet();
                maxObservedInFlight.accumulateAndGet(active, Math::max);
                try {
                    Thread.sleep(60L);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                } finally {
                    currentInFlight.decrementAndGet();
                }
                exchange.sendResponseHeaders(200, -1);
            });
            server.createContext("/oversized", exchange -> {
                byte[] big = new byte[512];
                exchange.sendResponseHeaders(200, big.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(big);
                }
            });
            server.start();

            int port = server.getAddress().getPort();
            WorkerProperties props = new WorkerProperties();
            props.setAllowedPorts(Set.of(port));
            props.setMaxConcurrency(10);
            props.setMaxPerHost(2);
            props.setMaxResponseBodyBytes(128);

            SsrfValidator localValidator = new SsrfValidator(Set.of(port), InetAddress::getAllByName) {
                @Override
                public ValidatedTarget validateAndResolve(URI uri) {
                    return new ValidatedTarget(uri, uri.getHost(), uri.getPort(), List.of(InetAddress.getLoopbackAddress()));
                }
            };

            SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
            WorkerMetrics metrics = new WorkerMetrics(meterRegistry);
            executor = new JavaHttpCheckExecutor(
                    props,
                    new AesGcmRequestConfigEncryptor(1, "1:" + TEST_KEY_BASE64),
                    localValidator,
                    new ResponseAssertionEvaluator(OBJECT_MAPPER),
                    metrics,
                    Clock.systemUTC()
            );

            String baseUrl = "http://127.0.0.1:" + port;
            List<CompletableFuture<CheckResultEvent>> futures = new ArrayList<>();
            for (int i = 0; i < 6; i++) {
                CheckDueEvent ev = new CheckDueEvent(UUID.randomUUID(), UUID.randomUUID(), Instant.now(), 5000, 1L);
                futures.add(executor.execute(ev, sampleTarget(
                        ev.monitorRequestId(), baseUrl, "/concurrency", "GET", 60, 200, null, null, 1L, true, true)));
            }
            CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).get(10, TimeUnit.SECONDS);

            assertThat(maxObservedInFlight.get()).isLessThanOrEqualTo(2);
            assertThat(meterRegistry.get("monitor.urls.worker.active.concurrency").gauge().value()).isZero();

            // Oversized response with bodyContains assertion -> RESPONSE_TOO_LARGE
            RequestConfig bodyAssert = new RequestConfig(
                    1, List.of(), null, null,
                    new RequestConfig.AssertionsConfig(null, List.of("UP"), null, null));
            CheckDueEvent bigEv = new CheckDueEvent(UUID.randomUUID(), UUID.randomUUID(), Instant.now(), 5000, 1L);
            CheckResultEvent bigRes = executor.execute(bigEv, sampleTarget(
                    bigEv.monitorRequestId(), baseUrl, "/oversized", "GET", 60, 200, null, bodyAssert, 1L, true, true))
                    .get(5, TimeUnit.SECONDS);
            assertThat(bigRes.isSuccess()).isFalse();
            assertThat(bigRes.errorType()).isEqualTo("RESPONSE_TOO_LARGE");

            // DNS rebinding defense: 1st lookup returns public IP, 2nd lookup right before sendAsync returns private IP
            AtomicInteger dnsLookups = new AtomicInteger(0);
            SsrfValidator rebindingValidator = new SsrfValidator(
                    Set.of(443),
                    host -> dnsLookups.incrementAndGet() == 1
                            ? new InetAddress[]{InetAddress.getByName("93.184.216.34")}
                            : new InetAddress[]{InetAddress.getByName("10.0.0.1")}
            );
            JavaHttpCheckExecutor rebindExecutor = new JavaHttpCheckExecutor(
                    new WorkerProperties(),
                    new AesGcmRequestConfigEncryptor(1, "1:" + TEST_KEY_BASE64),
                    rebindingValidator,
                    new ResponseAssertionEvaluator(OBJECT_MAPPER),
                    metrics,
                    Clock.systemUTC()
            );
            try {
                CheckDueEvent rebindEv = new CheckDueEvent(UUID.randomUUID(), UUID.randomUUID(), Instant.now(), 5000, 1L);
                CheckResultEvent rebindRes = rebindExecutor.execute(rebindEv, sampleTarget(
                        rebindEv.monitorRequestId(), "https://rebind.example.com", "/health",
                        "GET", 60, 200, null, null, 1L, true, true))
                        .get(5, TimeUnit.SECONDS);
                assertThat(rebindRes.isSuccess()).isFalse();
                assertThat(rebindRes.errorType()).isEqualTo("SSRF_BLOCKED");
                assertThat(dnsLookups.get()).isEqualTo(2);
            } finally {
                rebindExecutor.shutdown();
            }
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

        @Test
        void supportsApiKeyInHeaderClampsTimeoutHandlesContainerJsonAndDoesNotMangleShortUsernames() throws Exception {
            AtomicReference<String> receivedApiKey = new AtomicReference<>();
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/header-key", exchange -> {
                receivedApiKey.set(exchange.getRequestHeaders().getFirst("X-Monitor-Api-Key"));
                byte[] resp = "{\"data\":{\"nested\":true}}".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, resp.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(resp);
                }
            });
            server.createContext("/slow-clamped", exchange -> {
                try {
                    Thread.sleep(500L);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
                exchange.sendResponseHeaders(200, -1);
            });
            server.createContext("/status-500", exchange -> exchange.sendResponseHeaders(500, -1));
            server.start();

            int port = server.getAddress().getPort();
            WorkerProperties props = new WorkerProperties();
            props.setAllowedPorts(Set.of(port));
            props.setMaxRequestTimeoutMs(2000L);

            RequestConfigEncryptor encryptor = new AesGcmRequestConfigEncryptor(1, "1:" + TEST_KEY_BASE64);
            SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
            WorkerMetrics metrics = new WorkerMetrics(meterRegistry);
            executor = new JavaHttpCheckExecutor(
                    props,
                    encryptor,
                    localLoopbackValidator(port),
                    new ResponseAssertionEvaluator(OBJECT_MAPPER),
                    metrics,
                    Clock.systemUTC()
            );
            String baseUrl = "http://127.0.0.1:" + port;

            // 1. API_KEY in HEADER + ObjectNode JSONPath EQUALS -> clean ASSERTION_FAILED (CR-02, WR-07)
            RequestConfig headerKeyAndContainerConfig = encryptor.encryptForStorage(new RequestConfigInput(
                    1,
                    null,
                    null,
                    new RequestConfigInput.AuthInput(
                            RequestConfig.AuthType.API_KEY, null, null, null,
                            "X-Monitor-Api-Key", RequestConfig.ApiKeyLocation.HEADER, "header-api-key-secret-123"),
                    new RequestConfig.AssertionsConfig(null, null, null,
                            List.of(new RequestConfig.JsonPathAssertion("$.data", RequestConfig.JsonPathOperator.EQUALS, "ok")))
            ));
            CheckDueEvent headerKeyEvent = new CheckDueEvent(
                    UUID.randomUUID(), UUID.randomUUID(), Instant.now(), 2000, 1L);
            CheckResultEvent headerKeyRes = executor.execute(headerKeyEvent, sampleTarget(
                    headerKeyEvent.monitorRequestId(), baseUrl, "/header-key", "GET", 60, 200, null,
                    headerKeyAndContainerConfig, 1L, true, true)).get(5, TimeUnit.SECONDS);

            assertThat(receivedApiKey.get()).isEqualTo("header-api-key-secret-123");
            assertThat(headerKeyRes.isSuccess()).isFalse();
            assertThat(headerKeyRes.httpStatusCode()).isEqualTo(200);
            assertThat(headerKeyRes.errorType()).isEqualTo("ASSERTION_FAILED");

            // 2. Short username ("u") in BASIC auth must NOT corrupt error text while secrets/queries are scrubbed (WR-06)
            RequestConfig shortUserConfig = encryptor.encryptForStorage(new RequestConfigInput(
                    1,
                    null,
                    null,
                    new RequestConfigInput.AuthInput(
                            RequestConfig.AuthType.BASIC, null, "u", "secret-pass-99", null, null, null),
                    null
            ));
            CheckDueEvent shortUserEvent = new CheckDueEvent(
                    UUID.randomUUID(), UUID.randomUUID(), Instant.now(), 2000, 1L);
            CheckResultEvent shortUserRes = executor.execute(shortUserEvent, sampleTarget(
                    shortUserEvent.monitorRequestId(), baseUrl, "/status-500?api_key=query-key-leak",
                    "GET", 60, 200, null, shortUserConfig, 1L, true, true)).get(5, TimeUnit.SECONDS);
            assertThat(shortUserRes.isSuccess()).isFalse();
            assertThat(shortUserRes.errorType()).isEqualTo("STATUS_MISMATCH");
            assertThat(shortUserRes.errorMessage()).isEqualTo("HTTP status 500 did not match expected 200");

            String scrubbedDirect = JavaHttpCheckExecutor.sanitizeErrorMessage(
                    "status failed for user u at https://api.example.com/v1?api_key=k1 with Bearer ab and secret-pass-99",
                    List.of("u", "secret-pass-99")
            );
            assertThat(scrubbedDirect)
                    .contains("status failed for user u")
                    .contains("https://api.example.com/v1?[REDACTED]")
                    .contains("Bearer [REDACTED]")
                    .doesNotContain("k1")
                    .doesNotContain("secret-pass-99");

            // 3. Huge timeoutMs clamped to maxRequestTimeoutMs (100ms) -> TIMEOUT (CR-03)
            props.setMaxRequestTimeoutMs(100L);
            CheckDueEvent hugeTimeoutEvent = new CheckDueEvent(
                    UUID.randomUUID(), UUID.randomUUID(), Instant.now(), 60_000, 1L);
            CheckResultEvent clampedRes = executor.execute(hugeTimeoutEvent, sampleTarget(
                    hugeTimeoutEvent.monitorRequestId(), baseUrl, "/slow-clamped", "GET", 60, 200, null,
                    null, 1L, true, true)).get(5, TimeUnit.SECONDS);
            assertThat(clampedRes.isSuccess()).isFalse();
            assertThat(clampedRes.errorType()).isEqualTo("TIMEOUT");
            assertThat(clampedRes.errorMessage()).contains("100 ms");
        }

        @Test
        void separatesPermitWaitingFromHttpCallbacksAndReleasesPermitsOnUnexpectedPreSendFailure() throws Exception {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/slow-short", exchange -> {
                try {
                    Thread.sleep(25L);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
                exchange.sendResponseHeaders(200, -1);
            });
            server.createContext("/ok", exchange -> exchange.sendResponseHeaders(200, -1));
            server.start();

            int port = server.getAddress().getPort();
            String baseUrl = "http://127.0.0.1:" + port;
            RequestConfigEncryptor encryptor = new AesGcmRequestConfigEncryptor(1, "1:" + TEST_KEY_BASE64);

            // Part A (CR-01): maxConcurrency=4, maxPerHost=1, 12 concurrent requests > poolThreads=4 must never deadlock
            WorkerProperties concurrentProps = new WorkerProperties();
            concurrentProps.setAllowedPorts(Set.of(port));
            concurrentProps.setMaxConcurrency(4);
            concurrentProps.setMaxPerHost(1);
            SimpleMeterRegistry concurrentRegistry = new SimpleMeterRegistry();
            WorkerMetrics concurrentMetrics = new WorkerMetrics(concurrentRegistry);
            executor = new JavaHttpCheckExecutor(
                    concurrentProps,
                    encryptor,
                    localLoopbackValidator(port),
                    new ResponseAssertionEvaluator(OBJECT_MAPPER),
                    concurrentMetrics,
                    Clock.systemUTC()
            );

            List<CompletableFuture<CheckResultEvent>> batch = new ArrayList<>();
            for (int i = 0; i < 12; i++) {
                CheckDueEvent ev = new CheckDueEvent(UUID.randomUUID(), UUID.randomUUID(), Instant.now(), 5000, 1L);
                batch.add(executor.execute(ev, sampleTarget(
                        ev.monitorRequestId(), baseUrl, "/slow-short", "GET", 60, 200, null, null, 1L, true, true)));
            }
            CompletableFuture.allOf(batch.toArray(CompletableFuture[]::new)).get(10, TimeUnit.SECONDS);
            for (CompletableFuture<CheckResultEvent> f : batch) {
                assertThat(f.get().isSuccess()).isTrue();
            }
            assertThat(concurrentRegistry.get("monitor.urls.worker.active.concurrency").gauge().value()).isZero();
            executor.shutdown();
            executor = null;

            // Part B (WR-02): unexpected RuntimeException before sendAsync releases single permit so subsequent request succeeds
            WorkerProperties singlePermitProps = new WorkerProperties();
            singlePermitProps.setAllowedPorts(Set.of(port));
            singlePermitProps.setMaxConcurrency(1);
            singlePermitProps.setMaxPerHost(1);
            AtomicInteger validateCalls = new AtomicInteger(0);
            SsrfValidator failingSecondCallValidator = new SsrfValidator(Set.of(port), InetAddress::getAllByName) {
                @Override
                public ValidatedTarget validateAndResolve(URI uri) {
                    if (validateCalls.incrementAndGet() == 2) {
                        throw new IllegalStateException("unexpected validator bug");
                    }
                    return new ValidatedTarget(
                            uri, uri.getHost(), uri.getPort(), List.of(InetAddress.getLoopbackAddress()));
                }
            };
            SimpleMeterRegistry leakRegistry = new SimpleMeterRegistry();
            WorkerMetrics leakMetrics = new WorkerMetrics(leakRegistry);
            executor = new JavaHttpCheckExecutor(
                    singlePermitProps,
                    encryptor,
                    failingSecondCallValidator,
                    new ResponseAssertionEvaluator(OBJECT_MAPPER),
                    leakMetrics,
                    Clock.systemUTC()
            );

            CheckDueEvent failingEv = new CheckDueEvent(UUID.randomUUID(), UUID.randomUUID(), Instant.now(), 5000, 1L);
            assertThatThrownBy(() -> executor.execute(failingEv, sampleTarget(
                    failingEv.monitorRequestId(), baseUrl, "/ok", "GET", 60, 200, null, null, 1L, true, true))
                    .get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(IllegalStateException.class);
            assertThat(leakRegistry.get("monitor.urls.worker.active.concurrency").gauge().value()).isZero();

            // Must still acquire the single permit and succeed
            CheckDueEvent followUpEv = new CheckDueEvent(UUID.randomUUID(), UUID.randomUUID(), Instant.now(), 5000, 1L);
            CheckResultEvent followUpRes = executor.execute(followUpEv, sampleTarget(
                    followUpEv.monitorRequestId(), baseUrl, "/ok", "GET", 60, 200, null, null, 1L, true, true))
                    .get(5, TimeUnit.SECONDS);
            assertThat(followUpRes.isSuccess()).isTrue();
            assertThat(leakRegistry.get("monitor.urls.worker.active.concurrency").gauge().value()).isZero();
        }

        @Test
        void mergesDefaultRequestConfigOnlyWhenInheritsMonitorDefaultsIsTrueHonorsOverridesAndOptOutAndScrubsSecrets()
                throws Exception {
            AtomicReference<String> receivedAuth = new AtomicReference<>();
            AtomicReference<String> receivedEnv = new AtomicReference<>();
            AtomicReference<String> receivedDefaultHeader = new AtomicReference<>();
            AtomicReference<String> receivedChildHeader = new AtomicReference<>();

            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/merged", exchange -> {
                receivedAuth.set(exchange.getRequestHeaders().getFirst("Authorization"));
                receivedEnv.set(exchange.getRequestHeaders().getFirst("X-Env"));
                receivedDefaultHeader.set(exchange.getRequestHeaders().getFirst("X-Default-Secret"));
                receivedChildHeader.set(exchange.getRequestHeaders().getFirst("X-Child-Secret"));
                byte[] resp = "{\"status\":\"UP\"}".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, resp.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(resp);
                }
            });
            server.start();

            int port = server.getAddress().getPort();
            String baseUrl = "http://127.0.0.1:" + port;
            WorkerProperties props = new WorkerProperties();
            props.setAllowedPorts(Set.of(port));

            RequestConfigEncryptor encryptor = new AesGcmRequestConfigEncryptor(1, "1:" + TEST_KEY_BASE64);
            SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
            WorkerMetrics metrics = new WorkerMetrics(meterRegistry);
            executor = new JavaHttpCheckExecutor(
                    props,
                    encryptor,
                    localLoopbackValidator(port),
                    new ResponseAssertionEvaluator(OBJECT_MAPPER),
                    metrics,
                    Clock.systemUTC()
            );

            RequestConfig defaultConfig = new RequestConfig(
                    1,
                    List.of(
                            new RequestConfig.HeaderEntry("X-Env", "staging", false, null),
                            new RequestConfig.HeaderEntry("X-Default-Secret", null, true,
                                    encryptor.encrypt("default-header-secret"))
                    ),
                    null,
                    new RequestConfig.AuthConfig(
                            RequestConfig.AuthType.BEARER,
                            encryptor.encrypt("default-bearer-secret"),
                            null, null, null, null, null
                    ),
                    null
            );

            // 1. inheritsMonitorDefaults = true: inherits default BEARER auth & X-Default-Secret, child overrides X-Env
            RequestConfig childInheriting = new RequestConfig(
                    1,
                    List.of(
                            new RequestConfig.HeaderEntry("x-env", "prod", false, null),
                            new RequestConfig.HeaderEntry("X-Child-Secret", null, true,
                                    encryptor.encrypt("child-header-secret"))
                    ),
                    null,
                    null,
                    new RequestConfig.AssertionsConfig(
                            null, null, null,
                            List.of(new RequestConfig.JsonPathAssertion(
                                    "$.status", RequestConfig.JsonPathOperator.EQUALS, "UP"))
                    )
            );
            UUID req1 = UUID.randomUUID();
            CheckDueEvent ev1 = new CheckDueEvent(UUID.randomUUID(), req1, Instant.now(), 3000, 1L);
            MonitorExecutionTarget inheritingTarget = new MonitorExecutionTarget(
                    req1, UUID.randomUUID(), baseUrl, "/merged", "GET",
                    60, 3000, 200, null, childInheriting,
                    1L, true, true, Instant.now(), defaultConfig, true
            );
            CheckResultEvent res1 = executor.execute(ev1, inheritingTarget).get(5, TimeUnit.SECONDS);

            assertThat(res1.isSuccess()).isTrue();
            assertThat(receivedAuth.get()).isEqualTo("Bearer default-bearer-secret");
            assertThat(receivedEnv.get()).isEqualTo("prod");
            assertThat(receivedDefaultHeader.get()).isEqualTo("default-header-secret");
            assertThat(receivedChildHeader.get()).isEqualTo("child-header-secret");

            // 2. inheritsMonitorDefaults = true with explicit AuthConfig.none() opts out of default auth
            receivedAuth.set(null);
            receivedEnv.set(null);
            receivedDefaultHeader.set(null);
            receivedChildHeader.set(null);

            RequestConfig childOptOutAuth = new RequestConfig(
                    1,
                    List.of(new RequestConfig.HeaderEntry("X-Child-Only", "yes", false, null)),
                    null,
                    RequestConfig.AuthConfig.none(),
                    null
            );
            UUID req2 = UUID.randomUUID();
            CheckDueEvent ev2 = new CheckDueEvent(UUID.randomUUID(), req2, Instant.now(), 3000, 1L);
            MonitorExecutionTarget optOutAuthTarget = new MonitorExecutionTarget(
                    req2, UUID.randomUUID(), baseUrl, "/merged", "GET",
                    60, 3000, 200, null, childOptOutAuth,
                    1L, true, true, Instant.now(), defaultConfig, true
            );
            CheckResultEvent res2 = executor.execute(ev2, optOutAuthTarget).get(5, TimeUnit.SECONDS);

            assertThat(res2.isSuccess()).isTrue();
            assertThat(receivedAuth.get()).isNull();
            assertThat(receivedEnv.get()).isEqualTo("staging");
            assertThat(receivedDefaultHeader.get()).isEqualTo("default-header-secret");

            // 3. inheritsMonitorDefaults = false blocks defaultRequestConfig inheritance even when non-null
            receivedAuth.set(null);
            receivedEnv.set(null);
            receivedDefaultHeader.set(null);

            RequestConfig childNonInheriting = new RequestConfig(
                    1,
                    List.of(new RequestConfig.HeaderEntry("X-Child-Secret", null, true,
                            encryptor.encrypt("child-only-secret"))),
                    null,
                    null,
                    null
            );
            UUID req3 = UUID.randomUUID();
            CheckDueEvent ev3 = new CheckDueEvent(UUID.randomUUID(), req3, Instant.now(), 3000, 1L);
            MonitorExecutionTarget nonInheritingTarget = new MonitorExecutionTarget(
                    req3, UUID.randomUUID(), baseUrl, "/merged", "GET",
                    60, 3000, 200, null, childNonInheriting,
                    1L, true, true, Instant.now(), defaultConfig, false
            );
            CheckResultEvent res3 = executor.execute(ev3, nonInheritingTarget).get(5, TimeUnit.SECONDS);

            assertThat(res3.isSuccess()).isTrue();
            assertThat(receivedAuth.get()).isNull();
            assertThat(receivedEnv.get()).isNull();
            assertThat(receivedDefaultHeader.get()).isNull();
            assertThat(receivedChildHeader.get()).isEqualTo("child-only-secret");

            // 4. Legacy 14-arg sampleTarget defaults inheritsMonitorDefaults = false and passes untouched
            MonitorExecutionTarget legacyTarget = sampleTarget(
                    UUID.randomUUID(), baseUrl, "/merged", "GET",
                    60, 200, null, null, 1L, true, true
            );
            assertThat(legacyTarget.inheritsMonitorDefaults()).isFalse();
            assertThat(legacyTarget.defaultRequestConfig()).isNull();
            CheckDueEvent ev4 = new CheckDueEvent(UUID.randomUUID(), legacyTarget.id(), Instant.now(), 3000, 1L);
            assertThat(executor.execute(ev4, legacyTarget).get(5, TimeUnit.SECONDS).isSuccess()).isTrue();

            // 5. Error message scrubbing covers both default and child decrypted secrets
            AtomicInteger lookups = new AtomicInteger(0);
            SsrfValidator secretLeakingValidator = new SsrfValidator(Set.of(port), InetAddress::getAllByName) {
                @Override
                public ValidatedTarget validateAndResolve(URI uri) {
                    if (lookups.incrementAndGet() == 2) {
                        throw new SsrfBlockedException(
                                "Blocked connection with default-bearer-secret default-header-secret child-header-secret");
                    }
                    return new ValidatedTarget(
                            uri, uri.getHost(), uri.getPort(), List.of(InetAddress.getLoopbackAddress()));
                }
            };
            JavaHttpCheckExecutor scrubExecutor = new JavaHttpCheckExecutor(
                    props,
                    encryptor,
                    secretLeakingValidator,
                    new ResponseAssertionEvaluator(OBJECT_MAPPER),
                    metrics,
                    Clock.systemUTC()
            );
            try {
                CheckResultEvent scrubRes = scrubExecutor.execute(ev1, inheritingTarget).get(5, TimeUnit.SECONDS);
                assertThat(scrubRes.isSuccess()).isFalse();
                assertThat(scrubRes.errorType()).isEqualTo("SSRF_BLOCKED");
                assertThat(scrubRes.errorMessage())
                        .contains("[REDACTED]")
                        .doesNotContain("default-bearer-secret")
                        .doesNotContain("default-header-secret")
                        .doesNotContain("child-header-secret");
            } finally {
                scrubExecutor.shutdown();
            }
        }
    }

    @Nested
    class CheckDueConsumerAndRetryTests {

        @SuppressWarnings("unchecked")
        private KafkaTemplate<String, String> mockKafkaTemplate(List<ProducerRecord<String, String>> capturedRecords, boolean failResults, boolean failAll) {
            KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
            when(template.send(anyString(), anyString(), anyString())).thenAnswer(inv -> {
                String topic = inv.getArgument(0);
                String key = inv.getArgument(1);
                String val = inv.getArgument(2);
                ProducerRecord<String, String> rec = new ProducerRecord<>(topic, key, val);
                capturedRecords.add(rec);
                if (failAll || (failResults && KafkaTopics.CHECKS_RESULTS.equals(topic))) {
                    return CompletableFuture.failedFuture(new RuntimeException("Kafka broker unavailable"));
                }
                return CompletableFuture.completedFuture(new SendResult<>(rec, dummyMetadata(topic)));
            });
            when(template.send(any(ProducerRecord.class))).thenAnswer(inv -> {
                ProducerRecord<String, String> rec = inv.getArgument(0);
                capturedRecords.add(rec);
                if (failAll) {
                    return CompletableFuture.failedFuture(new RuntimeException("Kafka broker unavailable"));
                }
                return CompletableFuture.completedFuture(new SendResult<>(rec, dummyMetadata(rec.topic())));
            });
            return template;
        }

        private static RecordMetadata dummyMetadata(String topic) {
            return new RecordMetadata(new TopicPartition(topic, 0), 0L, 0, 0L, 0, 0);
        }

        @Test
        void batchBarrierAcksOnlyWhenAllRecordsSucceedOrHandOff() throws Exception {
            MutableClock clock = new MutableClock(Instant.parse("2026-11-30T11:00:00Z"));
            WorkerProperties props = new WorkerProperties();
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            WorkerMetrics metrics = new WorkerMetrics(registry);

            List<ProducerRecord<String, String>> sent = new ArrayList<>();
            CheckResultProducer producer = new CheckResultProducer(
                    mockKafkaTemplate(sent, false, false), OBJECT_MAPPER, metrics);

            MonitorRequestRepository repo = mock(MonitorRequestRepository.class);
            WorkerConfigCache cache = new WorkerConfigCache(repo, 20L, 100, metrics, clock);
            HttpCheckExecutor exec = mock(HttpCheckExecutor.class);

            UUID req1 = UUID.randomUUID();
            UUID req2 = UUID.randomUUID();
            CheckDueEvent ev1 = new CheckDueEvent(UUID.randomUUID(), req1, clock.instant(), 2000, 1L);
            CheckDueEvent ev2 = new CheckDueEvent(UUID.randomUUID(), req2, clock.instant(), 2000, 1L);

            when(repo.findExecutionTargetById(req1)).thenReturn(Optional.of(
                    sampleTarget(req1, "https://example.com", "/1", "GET", 60, 200, null, null, 1L, true, true)));
            when(repo.findExecutionTargetById(req2)).thenReturn(Optional.of(
                    sampleTarget(req2, "https://example.com", "/2", "GET", 60, 200, null, null, 1L, true, true)));

            CountDownLatch secondDone = new CountDownLatch(1);
            when(exec.execute(eq(ev1), any())).thenReturn(CompletableFuture.completedFuture(
                    new CheckResultEvent(ev1.executionId(), req1, true, 200, 10L, null, null, ev1.scheduledAt(), clock.instant())));
            when(exec.execute(eq(ev2), any())).thenAnswer(inv -> CompletableFuture.supplyAsync(() -> {
                secondDone.countDown();
                return new CheckResultEvent(ev2.executionId(), req2, true, 200, 15L, null, null, ev2.scheduledAt(), clock.instant());
            }));

            CheckDueConsumer consumer = new CheckDueConsumer(cache, exec, producer, props, OBJECT_MAPPER, metrics, clock);
            try {
                Acknowledgment ack = mock(Acknowledgment.class);
                consumer.onBatch(List.of(
                        new ConsumerRecord<>(KafkaTopics.CHECKS_DUE, 0, 1L, req1.toString(), OBJECT_MAPPER.writeValueAsString(ev1)),
                        new ConsumerRecord<>(KafkaTopics.CHECKS_DUE, 0, 2L, req2.toString(), OBJECT_MAPPER.writeValueAsString(ev2))
                ), ack);

                assertThat(secondDone.getCount()).isZero();
                verify(ack, times(1)).acknowledge();
                assertThat(sent).hasSize(2);
                assertThat(sent).allMatch(r -> KafkaTopics.CHECKS_RESULTS.equals(r.topic()));
                assertThat(registry.get("monitor.urls.worker.results.published").tag("outcome", "success").counter().count())
                        .isEqualTo(2.0);
            } finally {
                consumer.shutdown();
            }
        }

        @Test
        void batchBarrierDoesNotAckIfKafkaPublishAndFallbackBothFail() throws Exception {
            MutableClock clock = new MutableClock(Instant.parse("2026-11-30T11:00:00Z"));
            WorkerProperties props = new WorkerProperties();
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            WorkerMetrics metrics = new WorkerMetrics(registry);

            List<ProducerRecord<String, String>> sent = new ArrayList<>();
            CheckResultProducer producer = new CheckResultProducer(
                    mockKafkaTemplate(sent, true, true), OBJECT_MAPPER, metrics);

            MonitorRequestRepository repo = mock(MonitorRequestRepository.class);
            WorkerConfigCache cache = new WorkerConfigCache(repo, 20L, 100, metrics, clock);
            HttpCheckExecutor exec = mock(HttpCheckExecutor.class);

            UUID req1 = UUID.randomUUID();
            CheckDueEvent ev1 = new CheckDueEvent(UUID.randomUUID(), req1, clock.instant(), 2000, 1L);
            when(repo.findExecutionTargetById(req1)).thenReturn(Optional.of(
                    sampleTarget(req1, "https://example.com", "/1", "GET", 60, 200, null, null, 1L, true, true)));
            when(exec.execute(eq(ev1), any())).thenReturn(CompletableFuture.completedFuture(
                    new CheckResultEvent(ev1.executionId(), req1, true, 200, 10L, null, null, ev1.scheduledAt(), clock.instant())));

            CheckDueConsumer consumer = new CheckDueConsumer(cache, exec, producer, props, OBJECT_MAPPER, metrics, clock);
            try {
                Acknowledgment ack = mock(Acknowledgment.class);
                ConsumerRecord<String, String> rec = new ConsumerRecord<>(
                        KafkaTopics.CHECKS_DUE, 0, 1L, req1.toString(), OBJECT_MAPPER.writeValueAsString(ev1));

                assertThatThrownBy(() -> consumer.onBatch(List.of(rec), ack))
                        .isInstanceOf(IllegalStateException.class);
                verify(ack, never()).acknowledge();
            } finally {
                consumer.shutdown();
            }
        }

        @Test
        void discardsCoarseStaleRefinedStaleInactiveAndRoutesMalformedOrDecryptErrorToDlq() throws Exception {
            MutableClock clock = new MutableClock(Instant.parse("2026-11-30T11:05:00Z"));
            WorkerProperties props = new WorkerProperties();
            props.setStalenessThresholdSeconds(60L);
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            WorkerMetrics metrics = new WorkerMetrics(registry);

            List<ProducerRecord<String, String>> sent = new ArrayList<>();
            CheckResultProducer producer = new CheckResultProducer(
                    mockKafkaTemplate(sent, false, false), OBJECT_MAPPER, metrics);

            MonitorRequestRepository repo = mock(MonitorRequestRepository.class);
            WorkerConfigCache cache = new WorkerConfigCache(repo, 20L, 100, metrics, clock);
            HttpCheckExecutor exec = mock(HttpCheckExecutor.class);

            // 1. Coarse stale (65s > 60s)
            UUID coarseReq = UUID.randomUUID();
            CheckDueEvent coarseStale = new CheckDueEvent(
                    UUID.randomUUID(), coarseReq, clock.instant().minusSeconds(65), 2000, 1L);

            // 2. Refined stale (interval=30s, age=35s <= 60s)
            UUID refinedReq = UUID.randomUUID();
            CheckDueEvent refinedStale = new CheckDueEvent(
                    UUID.randomUUID(), refinedReq, clock.instant().minusSeconds(35), 2000, 1L);
            when(repo.findExecutionTargetById(refinedReq)).thenReturn(Optional.of(
                    sampleTarget(refinedReq, "https://example.com", "/", "GET", 30, 200, null, null, 1L, true, true)));

            // 3. Inactive monitor
            UUID inactiveReq = UUID.randomUUID();
            CheckDueEvent inactiveEvent = new CheckDueEvent(
                    UUID.randomUUID(), inactiveReq, clock.instant().minusSeconds(5), 2000, 1L);
            when(repo.findExecutionTargetById(inactiveReq)).thenReturn(Optional.of(
                    sampleTarget(inactiveReq, "https://example.com", "/", "GET", 60, 200, null, null, 1L, false, true)));

            // 4. Decrypt error -> DLQ decrypt_error
            UUID decryptReq = UUID.randomUUID();
            CheckDueEvent decryptEvent = new CheckDueEvent(
                    UUID.randomUUID(), decryptReq, clock.instant().minusSeconds(5), 2000, 1L);
            when(repo.findExecutionTargetById(decryptReq)).thenReturn(Optional.of(
                    sampleTarget(decryptReq, "https://example.com", "/", "GET", 60, 200, null, null, 1L, true, true)));
            when(exec.execute(eq(decryptEvent), any())).thenReturn(
                    CompletableFuture.failedFuture(new ConfigDecryptionException("bad key", new IllegalStateException())));

            CheckDueConsumer consumer = new CheckDueConsumer(cache, exec, producer, props, OBJECT_MAPPER, metrics, clock);
            try {
                Acknowledgment ack = mock(Acknowledgment.class);
                consumer.onBatch(List.of(
                        new ConsumerRecord<>(KafkaTopics.CHECKS_DUE, 0, 10L, coarseReq.toString(), OBJECT_MAPPER.writeValueAsString(coarseStale)),
                        new ConsumerRecord<>(KafkaTopics.CHECKS_DUE, 0, 11L, refinedReq.toString(), OBJECT_MAPPER.writeValueAsString(refinedStale)),
                        new ConsumerRecord<>(KafkaTopics.CHECKS_DUE, 0, 12L, inactiveReq.toString(), OBJECT_MAPPER.writeValueAsString(inactiveEvent)),
                        new ConsumerRecord<>(KafkaTopics.CHECKS_DUE, 0, 13L, decryptReq.toString(), OBJECT_MAPPER.writeValueAsString(decryptEvent)),
                        new ConsumerRecord<>(KafkaTopics.CHECKS_DUE, 0, 14L, "bad-key", "{not-json")
                ), ack);

                verify(ack, times(1)).acknowledge();
                assertThat(registry.get("monitor.urls.worker.stale.jobs.discarded").counter().count()).isEqualTo(3.0);
                assertThat(sent).hasSize(2);
                assertThat(sent).allMatch(r -> KafkaTopics.CHECKS_DUE_DLQ.equals(r.topic()));
                assertThat(registry.get("monitor.urls.worker.dlq").tag("reason", "malformed").counter().count()).isEqualTo(1.0);
                assertThat(registry.get("monitor.urls.worker.dlq").tag("reason", "decrypt_error").counter().count()).isEqualTo(1.0);
            } finally {
                consumer.shutdown();
            }
        }

        @Test
        void routesTransientFailureToRetryWithBackoffAndExhaustsToDlqAfterMaxAttempts() throws Exception {
            MutableClock clock = new MutableClock(Instant.parse("2026-11-30T11:10:00Z"));
            WorkerProperties props = new WorkerProperties();
            props.setRetryMaxAttempts(3);
            props.setRetryDelaysMs(List.of(5000L, 15000L, 30000L));
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            WorkerMetrics metrics = new WorkerMetrics(registry);

            List<ProducerRecord<String, String>> sent = new ArrayList<>();
            CheckResultProducer producer = new CheckResultProducer(
                    mockKafkaTemplate(sent, false, false), OBJECT_MAPPER, metrics);

            MonitorRequestRepository repo = mock(MonitorRequestRepository.class);
            WorkerConfigCache cache = new WorkerConfigCache(repo, 20L, 100, metrics, clock);
            HttpCheckExecutor exec = mock(HttpCheckExecutor.class);

            UUID reqId = UUID.randomUUID();
            CheckDueEvent event = new CheckDueEvent(
                    UUID.randomUUID(), reqId, clock.instant().minusSeconds(2), 2000, 1L);
            String payload = OBJECT_MAPPER.writeValueAsString(event);

            // Simulate transient DB outage
            when(repo.findExecutionTargetById(reqId)).thenThrow(new RuntimeException("DB pool timeout"));

            CheckDueConsumer mainConsumer = new CheckDueConsumer(cache, exec, producer, props, OBJECT_MAPPER, metrics, clock);
            try {
                Acknowledgment ack = mock(Acknowledgment.class);
                mainConsumer.onBatch(List.of(
                        new ConsumerRecord<>(KafkaTopics.CHECKS_DUE, 0, 1L, reqId.toString(), payload)
                ), ack);
                verify(ack).acknowledge();
            } finally {
                mainConsumer.shutdown();
            }

            assertThat(sent).hasSize(1);
            ProducerRecord<String, String> retry1 = sent.get(0);
            assertThat(retry1.topic()).isEqualTo(KafkaTopics.CHECKS_DUE_RETRY);
            assertThat(new String(retry1.headers().lastHeader(CheckResultProducer.HEADER_RETRY_ATTEMPT).value(), StandardCharsets.UTF_8))
                    .isEqualTo("1");
            assertThat(new String(retry1.headers().lastHeader(CheckResultProducer.HEADER_RETRY_NOT_BEFORE_MS).value(), StandardCharsets.UTF_8))
                    .isEqualTo(Long.toString(clock.millis() + 5000L));

            // Retry consumer: stale check runs BEFORE sleep -> discards without sleeping
            AtomicLong sleptMs = new AtomicLong(0L);
            CheckDueRetryConsumer retryConsumer = new CheckDueRetryConsumer(
                    cache, exec, producer, props, OBJECT_MAPPER, metrics, clock,
                    ms -> sleptMs.addAndGet(ms)
            );

            // Attempt 3 exhausted -> routes to checks.due.dlq with reason retry_exhausted
            RecordHeaders headersAttempt3 = new RecordHeaders();
            headersAttempt3.add(CheckResultProducer.HEADER_RETRY_ATTEMPT, "3".getBytes(StandardCharsets.UTF_8));
            headersAttempt3.add(CheckResultProducer.HEADER_RETRY_NOT_BEFORE_MS,
                    Long.toString(clock.millis() + 5000L).getBytes(StandardCharsets.UTF_8));

            ConsumerRecord<String, String> retryRecord3 = new ConsumerRecord<>(
                    KafkaTopics.CHECKS_DUE_RETRY, 0, 9L, 0L, null, 0, 0,
                    reqId.toString(), payload, headersAttempt3, Optional.empty()
            );
            Acknowledgment retryAck3 = mock(Acknowledgment.class);
            retryConsumer.onRetryMessage(retryRecord3, retryAck3);

            verify(retryAck3).acknowledge();
            assertThat(sleptMs.get()).isEqualTo(5000L);
            assertThat(sent).hasSize(2);
            ProducerRecord<String, String> dlqRecord = sent.get(1);
            assertThat(dlqRecord.topic()).isEqualTo(KafkaTopics.CHECKS_DUE_DLQ);
            assertThat(new String(dlqRecord.headers().lastHeader(CheckResultProducer.HEADER_DLQ_REASON).value(), StandardCharsets.UTF_8))
                    .isEqualTo("retry_exhausted");
            assertThat(registry.get("monitor.urls.worker.retries").tag("outcome", "exhausted").counter().count())
                    .isEqualTo(1.0);

            // Advance clock past staleness threshold -> retry consumer discards immediately WITHOUT sleeping
            sleptMs.set(0L);
            clock.advanceSeconds(70L);
            Acknowledgment staleRetryAck = mock(Acknowledgment.class);
            retryConsumer.onRetryMessage(retryRecord3, staleRetryAck);
            verify(staleRetryAck).acknowledge();
            assertThat(sleptMs.get()).isZero();
        }

        @Test
        void workerLifecycleRespectsProcessRoleGating() {
            KafkaListenerEndpointRegistry registry = mock(KafkaListenerEndpointRegistry.class);
            MessageListenerContainer dueContainer = mock(MessageListenerContainer.class);
            MessageListenerContainer retryContainer = mock(MessageListenerContainer.class);
            when(registry.getListenerContainer(CheckDueConsumer.LISTENER_ID)).thenReturn(dueContainer);
            when(registry.getListenerContainer(CheckDueRetryConsumer.LISTENER_ID)).thenReturn(retryContainer);

            ProcessRoleProperties apiOnly = new ProcessRoleProperties();
            apiOnly.setActive(ProcessRoleProperties.Role.API);
            WorkerLifecycle apiLifecycle = new WorkerLifecycle(apiOnly, registry);
            assertThat(apiLifecycle.isAutoStartup()).isFalse();
            apiLifecycle.start();
            assertThat(apiLifecycle.isRunning()).isFalse();
            verify(dueContainer, never()).start();
            verify(retryContainer, never()).start();

            ProcessRoleProperties workerRole = new ProcessRoleProperties();
            workerRole.setActive(ProcessRoleProperties.Role.WORKER);
            WorkerLifecycle workerLifecycle = new WorkerLifecycle(workerRole, registry);
            assertThat(workerLifecycle.isAutoStartup()).isTrue();
            workerLifecycle.start();
            assertThat(workerLifecycle.isRunning()).isTrue();
            verify(dueContainer, times(1)).start();
            verify(retryContainer, times(1)).start();

            when(dueContainer.isRunning()).thenReturn(true);
            when(retryContainer.isRunning()).thenReturn(true);
            workerLifecycle.stop();
            assertThat(workerLifecycle.isRunning()).isFalse();
            verify(dueContainer, times(1)).stop();
            verify(retryContainer, times(1)).stop();
        }

        @Test
        void batchTimeoutAndInterruptCancelIncompleteFuturesWithoutAcking() throws Exception {
            MutableClock clock = new MutableClock(Instant.parse("2026-11-30T11:15:00Z"));
            WorkerProperties props = new WorkerProperties();
            props.setBatchTimeoutMs(80L);
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            WorkerMetrics metrics = new WorkerMetrics(registry);

            List<ProducerRecord<String, String>> sent = new ArrayList<>();
            CheckResultProducer producer = new CheckResultProducer(
                    mockKafkaTemplate(sent, false, false), OBJECT_MAPPER, metrics);
            MonitorRequestRepository repo = mock(MonitorRequestRepository.class);
            WorkerConfigCache cache = new WorkerConfigCache(repo, 20L, 100, metrics, clock);
            HttpCheckExecutor exec = mock(HttpCheckExecutor.class);

            UUID okId = UUID.randomUUID();
            UUID hangId = UUID.randomUUID();
            CheckDueEvent okEv = new CheckDueEvent(UUID.randomUUID(), okId, clock.instant(), 2000, 1L);
            CheckDueEvent hangEv = new CheckDueEvent(UUID.randomUUID(), hangId, clock.instant(), 2000, 1L);

            when(repo.findExecutionTargetById(okId)).thenReturn(Optional.of(
                    sampleTarget(okId, "https://example.com", "/ok", "GET", 60, 200, null, null, 1L, true, true)));
            when(repo.findExecutionTargetById(hangId)).thenReturn(Optional.of(
                    sampleTarget(hangId, "https://example.com", "/hang", "GET", 60, 200, null, null, 1L, true, true)));

            when(exec.execute(eq(okEv), any())).thenReturn(CompletableFuture.completedFuture(
                    new CheckResultEvent(okEv.executionId(), okId, true, 200, 5L, null, null, okEv.scheduledAt(), clock.instant())));
            CompletableFuture<CheckResultEvent> hangingTimeoutFuture = new CompletableFuture<>();
            when(exec.execute(eq(hangEv), any())).thenReturn(hangingTimeoutFuture);

            CheckDueConsumer consumer = new CheckDueConsumer(cache, exec, producer, props, OBJECT_MAPPER, metrics, clock);
            try {
                Acknowledgment timeoutAck = mock(Acknowledgment.class);
                List<ConsumerRecord<String, String>> batch = List.of(
                        new ConsumerRecord<>(KafkaTopics.CHECKS_DUE, 0, 1L, okId.toString(), OBJECT_MAPPER.writeValueAsString(okEv)),
                        new ConsumerRecord<>(KafkaTopics.CHECKS_DUE, 0, 2L, hangId.toString(), OBJECT_MAPPER.writeValueAsString(hangEv))
                );
                assertThatThrownBy(() -> consumer.onBatch(batch, timeoutAck))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("Timed out");
                verify(timeoutAck, never()).acknowledge();
                assertThat(hangingTimeoutFuture.isCancelled()).isTrue();

                // InterruptedException path also cancels incomplete futures and preserves interrupt flag (WR-05)
                props.setBatchTimeoutMs(2000L);
                CompletableFuture<CheckResultEvent> hangingInterruptFuture = new CompletableFuture<>();
                CountDownLatch execStarted = new CountDownLatch(1);
                when(exec.execute(eq(hangEv), any())).thenAnswer(inv -> {
                    execStarted.countDown();
                    return hangingInterruptFuture;
                });
                Acknowledgment interruptAck = mock(Acknowledgment.class);
                Thread callerThread = Thread.currentThread();
                Thread interrupter = new Thread(() -> {
                    try {
                        if (execStarted.await(2, TimeUnit.SECONDS)) {
                            Thread.sleep(15L);
                            callerThread.interrupt();
                        }
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    }
                });
                interrupter.start();
                try {
                    consumer.onBatch(List.of(
                            new ConsumerRecord<>(KafkaTopics.CHECKS_DUE, 0, 3L, hangId.toString(), OBJECT_MAPPER.writeValueAsString(hangEv))
                    ), interruptAck);
                    assertThat(Thread.currentThread().isInterrupted()).isTrue();
                } finally {
                    Thread.interrupted();
                    interrupter.join(2000);
                }
                verify(interruptAck, never()).acknowledge();
                assertThat(hangingInterruptFuture.isCancelled()).isTrue();
            } finally {
                consumer.shutdown();
            }
        }

        @Test
        void routesLowerConfigVersionToRetryDiscardsMissingTargetAndSanitizesUnexpectedErrors() throws Exception {
            MutableClock clock = new MutableClock(Instant.parse("2026-11-30T11:20:00Z"));
            WorkerProperties props = new WorkerProperties();
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            WorkerMetrics metrics = new WorkerMetrics(registry);

            List<ProducerRecord<String, String>> sent = new ArrayList<>();
            CheckResultProducer producer = new CheckResultProducer(
                    mockKafkaTemplate(sent, false, false), OBJECT_MAPPER, metrics);
            MonitorRequestRepository repo = mock(MonitorRequestRepository.class);
            WorkerConfigCache cache = new WorkerConfigCache(repo, 20L, 100, metrics, clock);
            HttpCheckExecutor exec = mock(HttpCheckExecutor.class);

            // 1. target.version() < event.configVersion() -> routes to checks.due.retry
            UUID laggingId = UUID.randomUUID();
            CheckDueEvent laggingEv = new CheckDueEvent(UUID.randomUUID(), laggingId, clock.instant(), 2000, 3L);
            when(repo.findExecutionTargetById(laggingId)).thenReturn(Optional.of(
                    sampleTarget(laggingId, "https://example.com", "/lag", "GET", 60, 200, null, null, 2L, true, true)));

            // 2. targetOpt.isEmpty() -> discards cleanly
            UUID missingId = UUID.randomUUID();
            CheckDueEvent missingEv = new CheckDueEvent(UUID.randomUUID(), missingId, clock.instant(), 2000, 1L);
            when(repo.findExecutionTargetById(missingId)).thenReturn(Optional.empty());

            // 3. Unexpected HttpCheckExecutor exception with query secret + Bearer token -> sanitized in x-retry-error
            UUID leakId = UUID.randomUUID();
            CheckDueEvent leakEv = new CheckDueEvent(UUID.randomUUID(), leakId, clock.instant(), 2000, 1L);
            when(repo.findExecutionTargetById(leakId)).thenReturn(Optional.of(
                    sampleTarget(leakId, "https://example.com", "/leak", "GET", 60, 200, null, null, 1L, true, true)));
            when(exec.execute(eq(leakEv), any())).thenReturn(CompletableFuture.failedFuture(
                    new IllegalStateException("Boom calling https://api.example.com/health?api_key=leak-me with Bearer raw-bearer-secret")));

            CheckDueConsumer consumer = new CheckDueConsumer(cache, exec, producer, props, OBJECT_MAPPER, metrics, clock);
            try {
                Acknowledgment ack = mock(Acknowledgment.class);
                consumer.onBatch(List.of(
                        new ConsumerRecord<>(KafkaTopics.CHECKS_DUE, 0, 1L, laggingId.toString(), OBJECT_MAPPER.writeValueAsString(laggingEv)),
                        new ConsumerRecord<>(KafkaTopics.CHECKS_DUE, 0, 2L, missingId.toString(), OBJECT_MAPPER.writeValueAsString(missingEv)),
                        new ConsumerRecord<>(KafkaTopics.CHECKS_DUE, 0, 3L, leakId.toString(), OBJECT_MAPPER.writeValueAsString(leakEv))
                ), ack);

                verify(ack, times(1)).acknowledge();
                assertThat(registry.get("monitor.urls.worker.stale.jobs.discarded").counter().count()).isEqualTo(1.0);
                assertThat(sent).hasSize(2);
                assertThat(sent).allMatch(r -> KafkaTopics.CHECKS_DUE_RETRY.equals(r.topic()));

                ProducerRecord<String, String> leakRetry = sent.stream()
                        .filter(r -> leakId.toString().equals(r.key()))
                        .findFirst()
                        .orElseThrow();
                String retryErr = new String(
                        leakRetry.headers().lastHeader(CheckResultProducer.HEADER_RETRY_ERROR).value(),
                        StandardCharsets.UTF_8);
                assertThat(retryErr)
                        .contains("https://api.example.com/health?[REDACTED]")
                        .contains("Bearer [REDACTED]")
                        .doesNotContain("leak-me")
                        .doesNotContain("raw-bearer-secret");
            } finally {
                consumer.shutdown();
            }
        }

        @Test
        void retryConsumerHandlesMalformedPayloadAndSleeperInterruptionCleanly() throws Exception {
            MutableClock clock = new MutableClock(Instant.parse("2026-11-30T11:25:00Z"));
            WorkerProperties props = new WorkerProperties();
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            WorkerMetrics metrics = new WorkerMetrics(registry);

            List<ProducerRecord<String, String>> sent = new ArrayList<>();
            CheckResultProducer producer = new CheckResultProducer(
                    mockKafkaTemplate(sent, false, false), OBJECT_MAPPER, metrics);
            MonitorRequestRepository repo = mock(MonitorRequestRepository.class);
            WorkerConfigCache cache = new WorkerConfigCache(repo, 20L, 100, metrics, clock);
            HttpCheckExecutor exec = mock(HttpCheckExecutor.class);

            CheckDueRetryConsumer retryConsumer = new CheckDueRetryConsumer(
                    cache, exec, producer, props, OBJECT_MAPPER, metrics, clock,
                    ms -> {
                        throw new InterruptedException("sleep interrupted");
                    }
            );

            // 1. Malformed JSON in checks.due.retry -> routes to checks.due.dlq with reason=malformed and acks
            Acknowledgment malformedAck = mock(Acknowledgment.class);
            retryConsumer.onRetryMessage(
                    new ConsumerRecord<>(KafkaTopics.CHECKS_DUE_RETRY, 1, 5L, "bad-retry-key", "{bad-json"),
                    malformedAck
            );
            verify(malformedAck, times(1)).acknowledge();
            assertThat(sent).hasSize(1);
            ProducerRecord<String, String> dlqRec = sent.get(0);
            assertThat(dlqRec.topic()).isEqualTo(KafkaTopics.CHECKS_DUE_DLQ);
            assertThat(new String(dlqRec.headers().lastHeader(CheckResultProducer.HEADER_DLQ_REASON).value(), StandardCharsets.UTF_8))
                    .isEqualTo("malformed");

            // 2. InterruptedException during sleeper.sleep -> restores interrupt flag, does NOT ack, does NOT call exec
            UUID reqId = UUID.randomUUID();
            CheckDueEvent retryEv = new CheckDueEvent(UUID.randomUUID(), reqId, clock.instant().minusSeconds(2), 2000, 1L);
            RecordHeaders headers = new RecordHeaders();
            headers.add(CheckResultProducer.HEADER_RETRY_ATTEMPT, "1".getBytes(StandardCharsets.UTF_8));
            headers.add(CheckResultProducer.HEADER_RETRY_NOT_BEFORE_MS,
                    Long.toString(clock.millis() + 5000L).getBytes(StandardCharsets.UTF_8));
            ConsumerRecord<String, String> retryRecord = new ConsumerRecord<>(
                    KafkaTopics.CHECKS_DUE_RETRY, 1, 6L, 0L, null, 0, 0,
                    reqId.toString(), OBJECT_MAPPER.writeValueAsString(retryEv), headers, Optional.empty()
            );
            Acknowledgment interruptAck = mock(Acknowledgment.class);
            try {
                retryConsumer.onRetryMessage(retryRecord, interruptAck);
                assertThat(Thread.currentThread().isInterrupted()).isTrue();
            } finally {
                Thread.interrupted();
            }
            verify(interruptAck, never()).acknowledge();
            verify(exec, never()).execute(any(), any());
        }

        @Test
        void workerKafkaConfigConfiguresRetryConcurrencyAndExponentialBackoffErrorHandlers() {
            WorkerKafkaConfig config = new WorkerKafkaConfig();
            WorkerProperties props = new WorkerProperties();

            ConcurrentKafkaListenerContainerFactory<String, String> dueFactory =
                    config.workerKafkaListenerContainerFactory("localhost:9092", props);
            ConcurrentKafkaListenerContainerFactory<String, String> retryFactory =
                    config.workerRetryKafkaListenerContainerFactory("localhost:9092", props);

            ConcurrentMessageListenerContainer<String, String> dueContainer =
                    dueFactory.createContainer(KafkaTopics.CHECKS_DUE);
            ConcurrentMessageListenerContainer<String, String> retryContainer =
                    retryFactory.createContainer(KafkaTopics.CHECKS_DUE_RETRY);

            assertThat(dueFactory.isBatchListener()).isTrue();
            assertThat(dueContainer.getConcurrency()).isEqualTo(1);
            assertThat(dueContainer.getCommonErrorHandler()).isInstanceOf(DefaultErrorHandler.class);
            assertThat(((DefaultErrorHandler) dueContainer.getCommonErrorHandler()).isAckAfterHandle()).isFalse();

            assertThat(retryFactory.isBatchListener()).isFalse();
            assertThat(retryContainer.getConcurrency()).isEqualTo(KafkaTopics.CHECKS_DUE_RETRY_PARTITIONS);
            assertThat(retryContainer.getCommonErrorHandler()).isInstanceOf(DefaultErrorHandler.class);
            assertThat(((DefaultErrorHandler) retryContainer.getCommonErrorHandler()).isAckAfterHandle()).isFalse();
        }
    }
}
