package com.example.UrlMonitor.monitor;

import com.example.UrlMonitor.messaging.KafkaTopics;
import com.example.UrlMonitor.messaging.MonitorConfigEvent;
import com.example.UrlMonitor.messaging.MonitorConfigEventType;
import com.example.UrlMonitor.outbox.OutboxEvent;
import com.example.UrlMonitor.outbox.OutboxEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.FilterType;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.HttpStatusEntryPoint;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.user;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class MonitorAndRequestTests {

    private static final String KEY_V1 = Base64.getEncoder()
            .encodeToString("0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8));
    private static final String KEY_V2 = Base64.getEncoder()
            .encodeToString("fedcba9876543210fedcba9876543210".getBytes(StandardCharsets.UTF_8));

    @Nested
    class AesGcmEncryptorTests {

        @Test
        void encryptsSecretsWithFreshRandomIvsAutoClassifiesHeadersAndRedactsViews() {
            AesGcmRequestConfigEncryptor encryptor = new AesGcmRequestConfigEncryptor(
                    1, "1:" + KEY_V1);

            RequestConfigInput input = new RequestConfigInput(
                    1,
                    List.of(
                            new RequestConfigInput.HeaderInput("Authorization", "Bearer super-secret-jwt", false),
                            new RequestConfigInput.HeaderInput("cookie", "session=xyz123", null),
                            new RequestConfigInput.HeaderInput("X-API-KEY", "ak_live_999", false),
                            new RequestConfigInput.HeaderInput("X-Custom-Secret", "custom-secret", true),
                            new RequestConfigInput.HeaderInput("Accept", "application/json", false)
                    ),
                    new RequestConfigInput.BodyInput("application/json", "{\"password\":\"s3cr3t\"}", true),
                    new RequestConfigInput.AuthInput(
                            RequestConfig.AuthType.BASIC,
                            null,
                            "svc-user",
                            "svc-pass",
                            null,
                            null,
                            null
                    ),
                    new RequestConfig.AssertionsConfig(
                            List.of(200, 204),
                            List.of("ok"),
                            Map.of("Content-Type", "application/json"),
                            List.of(new RequestConfig.JsonPathAssertion("$.status", RequestConfig.JsonPathOperator.EQUALS, "UP"))
                    )
            );

            RequestConfig stored1 = encryptor.encryptForStorage(input);
            RequestConfig stored2 = encryptor.encryptForStorage(input);

            assertThat(stored1.headers()).hasSize(5);
            assertThat(stored1.headers().get(0).isSecret()).isTrue();
            assertThat(stored1.headers().get(0).value()).isNull();
            assertThat(stored1.headers().get(0).encryptedValue().keyVersion()).isEqualTo(1);
            assertThat(stored1.headers().get(1).isSecret()).isTrue();
            assertThat(stored1.headers().get(2).isSecret()).isTrue();
            assertThat(stored1.headers().get(3).isSecret()).isTrue();
            assertThat(stored1.headers().get(4).isSecret()).isFalse();
            assertThat(stored1.headers().get(4).value()).isEqualTo("application/json");
            assertThat(stored1.headers().get(4).encryptedValue()).isNull();

            // Fresh random 12-byte IV per encryption
            assertThat(stored1.headers().get(0).encryptedValue().iv())
                    .isNotEqualTo(stored2.headers().get(0).encryptedValue().iv());
            assertThat(Base64.getDecoder().decode(stored1.headers().get(0).encryptedValue().iv())).hasSize(12);

            // Secret body and auth credentials are encrypted
            assertThat(stored1.body().isSecret()).isTrue();
            assertThat(stored1.body().content()).isNull();
            assertThat(stored1.body().encryptedContent()).isNotNull();
            assertThat(stored1.auth().type()).isEqualTo(RequestConfig.AuthType.BASIC);
            assertThat(stored1.auth().username().ciphertext()).isNotEqualTo("svc-user");
            assertThat(stored1.auth().password().ciphertext()).isNotEqualTo("svc-pass");

            // Decryption restores plaintext for execution
            DecryptedRequestConfig decrypted = encryptor.decryptForExecution(stored1);
            assertThat(decrypted.headers().get(0).value()).isEqualTo("Bearer super-secret-jwt");
            assertThat(decrypted.headers().get(1).value()).isEqualTo("session=xyz123");
            assertThat(decrypted.headers().get(2).value()).isEqualTo("ak_live_999");
            assertThat(decrypted.headers().get(3).value()).isEqualTo("custom-secret");
            assertThat(decrypted.headers().get(4).value()).isEqualTo("application/json");
            assertThat(decrypted.body().content()).isEqualTo("{\"password\":\"s3cr3t\"}");
            assertThat(decrypted.auth().username()).isEqualTo("svc-user");
            assertThat(decrypted.auth().password()).isEqualTo("svc-pass");

            // Redacted API view masks all secrets and exposes no plaintext or ciphertext
            RequestConfigView view = encryptor.redactForApi(stored1);
            assertThat(view.headers().get(0).value()).isEqualTo(RequestConfigView.REDACTED_VALUE);
            assertThat(view.headers().get(4).value()).isEqualTo("application/json");
            assertThat(view.body().content()).isEqualTo(RequestConfigView.REDACTED_VALUE);
            assertThat(view.auth().hasCredentials()).isTrue();
            assertThat(view.auth().maskedCredential()).isEqualTo(RequestConfigView.REDACTED_VALUE);
            assertThat(view.assertions().acceptedStatusCodes()).containsExactly(200, 204);

            // toString() never leaks secrets
            assertThat(stored1.toString()).doesNotContain("super-secret-jwt", "svc-pass", "s3cr3t");
            assertThat(decrypted.toString()).doesNotContain("super-secret-jwt", "svc-pass", "s3cr3t");
            assertThat(input.toString()).doesNotContain("super-secret-jwt", "svc-pass", "s3cr3t");
        }

        @Test
        void supportsKeyRotationDecryptingOlderKeyVersionWhileEncryptingWithActiveKey() {
            AesGcmRequestConfigEncryptor v1Encryptor = new AesGcmRequestConfigEncryptor(1, "1:" + KEY_V1);
            RequestConfig storedV1 = v1Encryptor.encryptForStorage(new RequestConfigInput(
                    1,
                    List.of(new RequestConfigInput.HeaderInput("Authorization", "Bearer rotated-token", true)),
                    null,
                    new RequestConfigInput.AuthInput(
                            RequestConfig.AuthType.API_KEY, null, null, null,
                            "X-Partner-Key", RequestConfig.ApiKeyLocation.HEADER, "partner-secret"),
                    null
            ));

            AesGcmRequestConfigEncryptor rotatedEncryptor = new AesGcmRequestConfigEncryptor(
                    2, "1:" + KEY_V1 + ",2:" + KEY_V2);

            // Existing v1 envelope still decrypts under rotated key ring
            DecryptedRequestConfig decryptedOld = rotatedEncryptor.decryptForExecution(storedV1);
            assertThat(decryptedOld.headers().getFirst().value()).isEqualTo("Bearer rotated-token");
            assertThat(decryptedOld.auth().apiKeyValue()).isEqualTo("partner-secret");

            // New encryptions use keyVersion 2
            RequestConfig storedV2 = rotatedEncryptor.encryptForStorage(new RequestConfigInput(
                    1,
                    List.of(new RequestConfigInput.HeaderInput("Authorization", "Bearer new-token", true)),
                    null,
                    null,
                    null
            ));
            assertThat(storedV2.headers().getFirst().encryptedValue().keyVersion()).isEqualTo(2);
            assertThat(rotatedEncryptor.decryptForExecution(storedV2).headers().getFirst().value())
                    .isEqualTo("Bearer new-token");
        }

        @Test
        void rejectsOversizedBodyAndUnsupportedSchemaVersionAndMissingKey() {
            AesGcmRequestConfigEncryptor encryptor = new AesGcmRequestConfigEncryptor(1, "1:" + KEY_V1);

            String oversized = "a".repeat(AesGcmRequestConfigEncryptor.MAX_BODY_BYTES + 1);
            assertThatThrownBy(() -> encryptor.encryptForStorage(new RequestConfigInput(
                    1,
                    List.of(),
                    new RequestConfigInput.BodyInput("text/plain", oversized, false),
                    null,
                    null
            ))).isInstanceOf(MonitorValidationException.class)
                    .hasMessageContaining("64 KB");

            assertThatThrownBy(() -> encryptor.encryptForStorage(new RequestConfigInput(
                    2, List.of(), null, null, null
            ))).isInstanceOf(MonitorValidationException.class)
                    .hasMessageContaining("schemaVersion");

            assertThatThrownBy(() -> encryptor.encryptForStorage(new RequestConfigInput(
                    1,
                    List.of(),
                    null,
                    new RequestConfigInput.AuthInput(RequestConfig.AuthType.BEARER, " ", null, null, null, null, null),
                    null
            ))).isInstanceOf(MonitorValidationException.class);

            AesGcmRequestConfigEncryptor unconfigured = new AesGcmRequestConfigEncryptor(1, "");
            assertThatThrownBy(() -> unconfigured.encrypt("secret"))
                    .isInstanceOf(IllegalStateException.class);
        }

        @Test
        void rejectsCrlfOversizedCredentialsHeaderEqualsAndUnsafeJsonPaths() {
            AesGcmRequestConfigEncryptor encryptor = new AesGcmRequestConfigEncryptor(1, "1:" + KEY_V1);

            // Header name/value with CRLF or NUL
            assertThatThrownBy(() -> encryptor.encryptForStorage(new RequestConfigInput(
                    1,
                    List.of(new RequestConfigInput.HeaderInput("X-Test\r\nEvil", "val", false)),
                    null, null, null
            ))).isInstanceOf(MonitorValidationException.class);

            assertThatThrownBy(() -> encryptor.encryptForStorage(new RequestConfigInput(
                    1,
                    List.of(new RequestConfigInput.HeaderInput("X-Test", "val\nInjected: 1", false)),
                    null, null, null
            ))).isInstanceOf(MonitorValidationException.class);

            // Oversized and CRLF auth credentials
            assertThatThrownBy(() -> encryptor.encryptForStorage(new RequestConfigInput(
                    1, List.of(), null,
                    new RequestConfigInput.AuthInput(RequestConfig.AuthType.BEARER, "a".repeat(8193), null, null, null, null, null),
                    null
            ))).isInstanceOf(MonitorValidationException.class);

            assertThatThrownBy(() -> encryptor.encryptForStorage(new RequestConfigInput(
                    1, List.of(), null,
                    new RequestConfigInput.AuthInput(RequestConfig.AuthType.BASIC, null, "user\0", "pass", null, null, null),
                    null
            ))).isInstanceOf(MonitorValidationException.class);

            assertThatThrownBy(() -> encryptor.encryptForStorage(new RequestConfigInput(
                    1, List.of(), null,
                    new RequestConfigInput.AuthInput(
                            RequestConfig.AuthType.API_KEY, null, null, null,
                            "X-Key\r\n", RequestConfig.ApiKeyLocation.HEADER, "secret"),
                    null
            ))).isInstanceOf(MonitorValidationException.class);

            assertThatThrownBy(() -> encryptor.encryptForStorage(new RequestConfigInput(
                    1, List.of(), null,
                    new RequestConfigInput.AuthInput(
                            RequestConfig.AuthType.API_KEY, null, null, null,
                            "X-Key", RequestConfig.ApiKeyLocation.HEADER, "v".repeat(8193)),
                    null
            ))).isInstanceOf(MonitorValidationException.class);

            // headerEquals CRLF / length
            assertThatThrownBy(() -> encryptor.encryptForStorage(new RequestConfigInput(
                    1, List.of(), null, null,
                    new RequestConfig.AssertionsConfig(null, null, Map.of("X-H", "bad\r\nval"), null)
            ))).isInstanceOf(MonitorValidationException.class);

            // Unsafe / unbounded jsonPath expressions rejected; bounded dot/index paths accepted
            for (String badJsonPath : List.of("$", "$..secret", "$[?(@.id==1)]", "$.items[*]", "status")) {
                assertThatThrownBy(() -> encryptor.encryptForStorage(new RequestConfigInput(
                        1, List.of(), null, null,
                        new RequestConfig.AssertionsConfig(null, null, null,
                                List.of(new RequestConfig.JsonPathAssertion(badJsonPath, RequestConfig.JsonPathOperator.EXISTS, null)))
                ))).isInstanceOf(MonitorValidationException.class);
            }

            RequestConfig validNested = encryptor.encryptForStorage(new RequestConfigInput(
                    1, List.of(), null, null,
                    new RequestConfig.AssertionsConfig(null, null, null,
                            List.of(new RequestConfig.JsonPathAssertion("$.data.items[0].status_code", RequestConfig.JsonPathOperator.EQUALS, "OK")))
            ));
            assertThat(validNested.assertions().jsonPath()).hasSize(1);
        }
    }

    @Nested
    class MonitorServiceTests {

        private MonitorRepository monitorRepository;
        private MonitorRequestRepository monitorRequestRepository;
        private OutboxEventRepository outboxEventRepository;
        private MutableClock clock;
        private MonitorService monitorService;

        @BeforeEach
        void setUp() {
            monitorRepository = mock(MonitorRepository.class);
            monitorRequestRepository = mock(MonitorRequestRepository.class);
            outboxEventRepository = mock(OutboxEventRepository.class);
            clock = new MutableClock(Instant.parse("2026-11-28T22:00:00Z"));
            monitorService = new MonitorService(monitorRepository, monitorRequestRepository, outboxEventRepository, clock);
        }

        @Test
        void createAndOwnershipChecksEnforceValidationAndUserScope() {
            UUID ownerId = UUID.randomUUID();
            UUID otherUserId = UUID.randomUUID();
            UUID monitorId = UUID.randomUUID();

            when(monitorRepository.save(any(Monitor.class))).thenAnswer(inv -> {
                Monitor m = inv.getArgument(0);
                m.setId(monitorId);
                m.setCreatedAt(clock.instant());
                m.setUpdatedAt(clock.instant());
                return m;
            });

            MonitorResponse created = monitorService.createMonitor(
                    ownerId,
                    new CreateMonitorRequest("  Core API  ", "https://api.example.com", null));

            assertThat(created.id()).isEqualTo(monitorId);
            assertThat(created.userId()).isEqualTo(ownerId);
            assertThat(created.name()).isEqualTo("Core API");
            assertThat(created.url()).isEqualTo("https://api.example.com");
            assertThat(created.isActive()).isTrue();

            assertThatThrownBy(() -> monitorService.createMonitor(
                    ownerId,
                    new CreateMonitorRequest("Bad", "ftp://api.example.com", true)))
                    .isInstanceOf(MonitorValidationException.class);

            Monitor savedMonitor = new Monitor(ownerId, "Core API", "https://api.example.com", true);
            savedMonitor.setId(monitorId);
            when(monitorRepository.findById(monitorId)).thenReturn(Optional.of(savedMonitor));

            assertThatThrownBy(() -> monitorService.getMonitor(otherUserId, monitorId))
                    .isInstanceOf(MonitorAccessDeniedException.class);
            assertThatThrownBy(() -> monitorService.getMonitor(ownerId, UUID.randomUUID()))
                    .isInstanceOf(MonitorNotFoundException.class);
        }

        @Test
        void rejectsUserInfoFragmentsLocalhostAndRestrictedIpLiteralsInMonitorUrl() {
            UUID ownerId = UUID.randomUUID();

            for (String badUrl : List.of(
                    "https://user:pass@example.com/health",
                    "https://trusted.com@127.0.0.1/",
                    "https://example.com/path#frag",
                    "http://localhost:8080/health",
                    "https://api.localhost/v1",
                    "https://metadata.internal/latest",
                    "http://127.0.0.1:8080",
                    "http://169.254.169.254/latest/meta-data",
                    "http://10.0.0.1/internal",
                    "http://172.16.5.4/internal",
                    "http://192.168.1.10/admin",
                    "http://0.0.0.0:8080",
                    "http://224.0.0.1/mcast",
                    "http://[::1]:8080/health",
                    "http://[fe80::1]/link",
                    "http://[fc00::1]/ula",
                    "http://[fd12:3456:789a::1]/ula"
            )) {
                assertThatThrownBy(() -> monitorService.createMonitor(
                        ownerId,
                        new CreateMonitorRequest("Bad Target", badUrl, true)))
                        .as("Expected rejection for URL: %s", badUrl)
                        .isInstanceOf(MonitorValidationException.class);
            }

            when(monitorRepository.save(any(Monitor.class))).thenAnswer(inv -> {
                Monitor m = inv.getArgument(0);
                m.setId(UUID.randomUUID());
                return m;
            });
            assertThat(monitorService.createMonitor(ownerId, new CreateMonitorRequest("Public", "https://httpbin.org", true)).url())
                    .isEqualTo("https://httpbin.org");
            assertThat(monitorService.createMonitor(ownerId, new CreateMonitorRequest("Public DNS IP", "https://8.8.8.8", true)).url())
                    .isEqualTo("https://8.8.8.8");
        }

        @Test
        void parentPauseResumeAndMetadataEditPreserveChildAnchorsAndPreferencesPerS2() {
            UUID ownerId = UUID.randomUUID();
            UUID monitorId = UUID.randomUUID();
            Instant childAnchor = Instant.parse("2026-11-28T20:00:00Z");

            Monitor monitor = new Monitor(ownerId, "API", "https://api.example.com", true);
            monitor.setId(monitorId);

            MonitorRequest activeChild = buildRequest(monitorId, "Health", true, 3L, childAnchor);
            MonitorRequest pausedChild = buildRequest(monitorId, "Metrics", false, 2L, childAnchor);

            when(monitorRepository.findByIdForUpdate(monitorId)).thenReturn(Optional.of(monitor));
            when(monitorRepository.save(any(Monitor.class))).thenAnswer(inv -> inv.getArgument(0));
            when(monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(monitorId))
                    .thenReturn(List.of(activeChild, pausedChild));

            // 1. Metadata edit (name + url only) does NOT touch children or outbox
            clock.advanceSeconds(60);
            monitorService.updateMonitor(ownerId, monitorId, new UpdateMonitorRequest("API v2", "https://v2.example.com", null));
            verify(outboxEventRepository, never()).saveAll(any());
            assertThat(activeChild.getVersion()).isEqualTo(3L);
            assertThat(activeChild.getScheduleAnchorAt()).isEqualTo(childAnchor);

            // 2. Parent pause: propagates effectiveActive=false ONLY to activeChild without changing child.active or child.scheduleAnchorAt
            clock.advanceSeconds(60);
            monitorService.updateMonitor(ownerId, monitorId, new UpdateMonitorRequest(null, null, false));

            assertThat(activeChild.isActive()).isTrue();
            assertThat(activeChild.getVersion()).isEqualTo(4L);
            assertThat(activeChild.getScheduleAnchorAt()).isEqualTo(childAnchor);
            assertThat(pausedChild.isActive()).isFalse();
            assertThat(pausedChild.getVersion()).isEqualTo(2L);

            @SuppressWarnings("unchecked")
            ArgumentCaptor<List<OutboxEvent>> pauseCaptor = ArgumentCaptor.forClass(List.class);
            verify(outboxEventRepository).saveAll(pauseCaptor.capture());
            assertThat(pauseCaptor.getValue()).hasSize(1);
            MonitorConfigEvent pauseEvent = pauseCaptor.getValue().getFirst().getPayload();
            assertThat(pauseEvent.eventType()).isEqualTo(MonitorConfigEventType.REQUEST_PAUSED);
            assertThat(pauseEvent.version()).isEqualTo(4L);
            assertThat(pauseEvent.effectiveActive()).isFalse();
            assertThat(pauseEvent.scheduleAnchorAt()).isEqualTo(childAnchor);

            // 3. Parent resume: propagates effectiveActive=true ONLY to activeChild without resetting scheduleAnchorAt
            clock.advanceSeconds(60);
            monitorService.updateMonitor(ownerId, monitorId, new UpdateMonitorRequest(null, null, true));

            assertThat(activeChild.getVersion()).isEqualTo(5L);
            assertThat(activeChild.getScheduleAnchorAt()).isEqualTo(childAnchor);
            assertThat(pausedChild.getVersion()).isEqualTo(2L);

            verify(outboxEventRepository, times(2)).saveAll(pauseCaptor.capture());
            MonitorConfigEvent resumeEvent = pauseCaptor.getValue().getFirst().getPayload();
            assertThat(resumeEvent.eventType()).isEqualTo(MonitorConfigEventType.REQUEST_ACTIVATED);
            assertThat(resumeEvent.version()).isEqualTo(5L);
            assertThat(resumeEvent.effectiveActive()).isTrue();
            assertThat(resumeEvent.scheduleAnchorAt()).isEqualTo(childAnchor);
        }

        @Test
        void deleteMonitorEmitsRequestDeletedOutboxEventsForAllChildrenBeforeCascadeDelete() {
            UUID ownerId = UUID.randomUUID();
            UUID monitorId = UUID.randomUUID();
            Monitor monitor = new Monitor(ownerId, "API", "https://api.example.com", true);
            monitor.setId(monitorId);

            MonitorRequest child1 = buildRequest(monitorId, "Req 1", true, 2L, clock.instant());
            MonitorRequest child2 = buildRequest(monitorId, "Req 2", false, 5L, clock.instant());

            when(monitorRepository.findByIdForUpdate(monitorId)).thenReturn(Optional.of(monitor));
            when(monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(monitorId))
                    .thenReturn(List.of(child1, child2));

            monitorService.deleteMonitor(ownerId, monitorId);

            @SuppressWarnings("unchecked")
            ArgumentCaptor<List<OutboxEvent>> captor = ArgumentCaptor.forClass(List.class);
            verify(outboxEventRepository).saveAll(captor.capture());
            verify(outboxEventRepository).flush();
            verify(monitorRepository).delete(monitor);

            List<OutboxEvent> events = captor.getValue();
            assertThat(events).hasSize(2);
            assertThat(events.get(0).getPayload().eventType()).isEqualTo(MonitorConfigEventType.REQUEST_DELETED);
            assertThat(events.get(0).getPayload().version()).isEqualTo(3L);
            assertThat(events.get(0).getPayload().effectiveActive()).isFalse();
            assertThat(events.get(1).getPayload().eventType()).isEqualTo(MonitorConfigEventType.REQUEST_DELETED);
            assertThat(events.get(1).getPayload().version()).isEqualTo(6L);
        }
    }

    @Nested
    class MonitorRequestServiceTests {

        private MonitorRepository monitorRepository;
        private MonitorRequestRepository monitorRequestRepository;
        private OutboxEventRepository outboxEventRepository;
        private AesGcmRequestConfigEncryptor encryptor;
        private MutableClock clock;
        private MonitorRequestService service;

        @BeforeEach
        void setUp() {
            monitorRepository = mock(MonitorRepository.class);
            monitorRequestRepository = mock(MonitorRequestRepository.class);
            outboxEventRepository = mock(OutboxEventRepository.class);
            encryptor = new AesGcmRequestConfigEncryptor(1, "1:" + KEY_V1);
            clock = new MutableClock(Instant.parse("2026-11-28T22:00:00Z"));
            service = new MonitorRequestService(
                    monitorRepository, monitorRequestRepository, outboxEventRepository, encryptor, clock);
        }

        @Test
        void createAppliesSafeDefaultsEncryptsSecretsWritesOutboxAndWarnsOnNonIdempotentMethods() {
            UUID userId = UUID.randomUUID();
            UUID monitorId = UUID.randomUUID();
            Monitor monitor = new Monitor(userId, "API", "https://api.example.com", true);
            monitor.setId(monitorId);

            when(monitorRepository.findByIdForUpdate(monitorId)).thenReturn(Optional.of(monitor));
            when(monitorRequestRepository.countByMonitorId(monitorId)).thenReturn(0L);
            when(monitorRequestRepository.saveAndFlush(any(MonitorRequest.class))).thenAnswer(inv -> {
                MonitorRequest req = inv.getArgument(0);
                req.setId(UUID.randomUUID());
                req.setCreatedAt(clock.instant());
                req.setUpdatedAt(clock.instant());
                return req;
            });

            // Safe defaults: path -> "/", method -> "GET", no warnings
            MonitorRequestResponse getResp = service.createRequest(
                    userId,
                    monitorId,
                    new CreateMonitorRequestDto("Root Check", null, null, null, null, null, null, null, null, null, null));

            assertThat(getResp.path()).isEqualTo("/");
            assertThat(getResp.requestMethod()).isEqualTo("GET");
            assertThat(getResp.intervalSeconds()).isEqualTo(60);
            assertThat(getResp.timeoutMs()).isEqualTo(5000);
            assertThat(getResp.expectedStatusCode()).isEqualTo(200);
            assertThat(getResp.version()).isEqualTo(1L);
            assertThat(getResp.scheduleAnchorAt()).isEqualTo(clock.instant());
            assertThat(getResp.effectiveActive()).isTrue();
            assertThat(getResp.warnings()).isEmpty();

            // Non-idempotent POST with secret config: warnings emitted, secrets encrypted in DB and redacted in response
            RequestConfigInput secretInput = new RequestConfigInput(
                    1,
                    List.of(new RequestConfigInput.HeaderInput("Authorization", "Bearer top-secret", false)),
                    new RequestConfigInput.BodyInput("application/json", "{\"action\":\"charge\"}", true),
                    null,
                    null
            );

            MonitorRequestResponse postResp = service.createRequest(
                    userId,
                    monitorId,
                    new CreateMonitorRequestDto("Charge", "api/charge", "post", 120, 3000, 201, 400, 3, 2, secretInput, true));

            assertThat(postResp.path()).isEqualTo("/api/charge");
            assertThat(postResp.requestMethod()).isEqualTo("POST");
            assertThat(postResp.warnings()).hasSize(1);
            assertThat(postResp.warnings().getFirst()).contains("non-idempotent");
            assertThat(postResp.requestConfig().headers().getFirst().value()).isEqualTo(RequestConfigView.REDACTED_VALUE);
            assertThat(postResp.requestConfig().body().content()).isEqualTo(RequestConfigView.REDACTED_VALUE);

            ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
            verify(outboxEventRepository, times(2)).save(outboxCaptor.capture());
            OutboxEvent postOutbox = outboxCaptor.getAllValues().get(1);
            assertThat(postOutbox.getTopic()).isEqualTo(KafkaTopics.MONITOR_CONFIG_EVENTS);
            assertThat(postOutbox.getAggregateType()).isEqualTo(OutboxEvent.AGGREGATE_TYPE_MONITOR_REQUEST);
            assertThat(postOutbox.getPayload().eventType()).isEqualTo(MonitorConfigEventType.REQUEST_CREATED);
            assertThat(postOutbox.getPayload().version()).isEqualTo(1L);
        }

        @Test
        void enforcesMaximumFiveRequestsPerMonitorAndRejectsUnsupportedMethodsAndUrlsInPath() {
            UUID userId = UUID.randomUUID();
            UUID monitorId = UUID.randomUUID();
            Monitor monitor = new Monitor(userId, "API", "https://api.example.com", true);
            monitor.setId(monitorId);

            when(monitorRepository.findByIdForUpdate(monitorId)).thenReturn(Optional.of(monitor));
            when(monitorRequestRepository.countByMonitorId(monitorId)).thenReturn(5L);

            assertThatThrownBy(() -> service.createRequest(
                    userId,
                    monitorId,
                    new CreateMonitorRequestDto("Sixth", "/sixth", "GET", 60, 5000, 200, null, 3, 2, null, true)))
                    .isInstanceOf(RequestLimitExceededException.class)
                    .hasMessageContaining("maximum of 5");

            when(monitorRequestRepository.countByMonitorId(monitorId)).thenReturn(1L);
            assertThatThrownBy(() -> service.createRequest(
                    userId,
                    monitorId,
                    new CreateMonitorRequestDto("Bad Method", "/ok", "CONNECT", 60, 5000, 200, null, 3, 2, null, true)))
                    .isInstanceOf(MonitorValidationException.class);

            assertThatThrownBy(() -> service.createRequest(
                    userId,
                    monitorId,
                    new CreateMonitorRequestDto("Bad Path", "https://other.com/x", "GET", 60, 5000, 200, null, 3, 2, null, true)))
                    .isInstanceOf(MonitorValidationException.class);

            for (String dangerousPath : List.of(
                    "//169.254.169.254/latest/meta-data",
                    "//evil.com/steal",
                    "/\\evil.com",
                    "/ok#fragment",
                    "http:evil.com"
            )) {
                assertThatThrownBy(() -> service.createRequest(
                        userId,
                        monitorId,
                        new CreateMonitorRequestDto("Dangerous Path", dangerousPath, "GET", 60, 5000, 200, null, 3, 2, null, true)))
                        .as("Expected rejection for path: %s", dangerousPath)
                        .isInstanceOf(MonitorValidationException.class);
            }
        }

        @Test
        void updateRequestRejectsBlankPathOrMethodInsteadOfResettingToDefaults() {
            UUID userId = UUID.randomUUID();
            UUID monitorId = UUID.randomUUID();
            UUID requestId = UUID.randomUUID();

            Monitor monitor = new Monitor(userId, "API", "https://api.example.com", true);
            monitor.setId(monitorId);
            MonitorRequest req = buildRequest(monitorId, "Health", true, 1L, clock.instant());
            req.setId(requestId);
            req.setPath("/v1/orders");
            req.setRequestMethod("POST");

            when(monitorRepository.findByIdForUpdate(monitorId)).thenReturn(Optional.of(monitor));
            when(monitorRequestRepository.findByIdAndMonitorId(requestId, monitorId)).thenReturn(Optional.of(req));

            assertThatThrownBy(() -> service.updateRequest(
                    userId, monitorId, requestId,
                    new UpdateMonitorRequestDto(null, "   ", null, null, null, null, null, null, null, null, null)))
                    .isInstanceOf(MonitorValidationException.class);

            assertThatThrownBy(() -> service.updateRequest(
                    userId, monitorId, requestId,
                    new UpdateMonitorRequestDto(null, null, "", null, null, null, null, null, null, null, null)))
                    .isInstanceOf(MonitorValidationException.class);

            assertThat(req.getPath()).isEqualTo("/v1/orders");
            assertThat(req.getRequestMethod()).isEqualTo("POST");
            verify(monitorRequestRepository, never()).save(any());
        }

        @Test
        void updateRequestResetsAnchorOnlyOnIntervalChangeOrReactivationAndDeleteEmitsOutbox() {
            UUID userId = UUID.randomUUID();
            UUID monitorId = UUID.randomUUID();
            UUID requestId = UUID.randomUUID();
            Instant t0 = clock.instant();

            Monitor monitor = new Monitor(userId, "API", "https://api.example.com", true);
            monitor.setId(monitorId);
            MonitorRequest req = buildRequest(monitorId, "Health", true, 1L, t0);
            req.setId(requestId);

            when(monitorRepository.findByIdForUpdate(monitorId)).thenReturn(Optional.of(monitor));
            when(monitorRequestRepository.findByIdAndMonitorId(requestId, monitorId)).thenReturn(Optional.of(req));
            when(monitorRequestRepository.save(any(MonitorRequest.class))).thenAnswer(inv -> inv.getArgument(0));

            // 1. Update name/path/method only -> version=2, anchor stays t0
            clock.advanceSeconds(30);
            MonitorRequestResponse r2 = service.updateRequest(
                    userId, monitorId, requestId,
                    new UpdateMonitorRequestDto("Health v2", "/healthz", "HEAD", 60, null, null, null, null, null, null, null));
            assertThat(r2.version()).isEqualTo(2L);
            assertThat(r2.scheduleAnchorAt()).isEqualTo(t0);

            // 2. Update interval 60 -> 120 -> version=3, anchor resets to t1
            clock.advanceSeconds(30);
            Instant t1 = clock.instant();
            MonitorRequestResponse r3 = service.updateRequest(
                    userId, monitorId, requestId,
                    new UpdateMonitorRequestDto(null, null, null, 120, null, null, null, null, null, null, null));
            assertThat(r3.version()).isEqualTo(3L);
            assertThat(r3.scheduleAnchorAt()).isEqualTo(t1);

            // 3. Pause request (true -> false) -> version=4, anchor stays t1, REQUEST_PAUSED
            clock.advanceSeconds(30);
            MonitorRequestResponse r4 = service.updateRequest(
                    userId, monitorId, requestId,
                    new UpdateMonitorRequestDto(null, null, null, null, null, null, null, null, null, null, false));
            assertThat(r4.version()).isEqualTo(4L);
            assertThat(r4.scheduleAnchorAt()).isEqualTo(t1);
            assertThat(r4.effectiveActive()).isFalse();

            // 4. Reactivate request (false -> true) -> version=5, anchor resets to t2, REQUEST_ACTIVATED
            clock.advanceSeconds(30);
            Instant t2 = clock.instant();
            MonitorRequestResponse r5 = service.updateRequest(
                    userId, monitorId, requestId,
                    new UpdateMonitorRequestDto(null, null, null, null, null, null, null, null, null, null, true));
            assertThat(r5.version()).isEqualTo(5L);
            assertThat(r5.scheduleAnchorAt()).isEqualTo(t2);
            assertThat(r5.effectiveActive()).isTrue();

            // 5. Delete request -> version=6 REQUEST_DELETED outbox + entity delete
            clock.advanceSeconds(30);
            service.deleteRequest(userId, monitorId, requestId);

            ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
            verify(outboxEventRepository, times(5)).save(outboxCaptor.capture());
            List<OutboxEvent> savedEvents = outboxCaptor.getAllValues();
            assertThat(savedEvents.get(0).getPayload().eventType()).isEqualTo(MonitorConfigEventType.REQUEST_UPDATED);
            assertThat(savedEvents.get(1).getPayload().eventType()).isEqualTo(MonitorConfigEventType.REQUEST_UPDATED);
            assertThat(savedEvents.get(2).getPayload().eventType()).isEqualTo(MonitorConfigEventType.REQUEST_PAUSED);
            assertThat(savedEvents.get(3).getPayload().eventType()).isEqualTo(MonitorConfigEventType.REQUEST_ACTIVATED);
            assertThat(savedEvents.get(4).getPayload().eventType()).isEqualTo(MonitorConfigEventType.REQUEST_DELETED);
            assertThat(savedEvents.get(4).getPayload().version()).isEqualTo(6L);
            assertThat(savedEvents.get(4).getPayload().effectiveActive()).isFalse();
            verify(monitorRequestRepository).delete(req);
        }
    }

    @Nested
    @WebMvcTest(
            controllers = {MonitorController.class, MonitorRequestController.class},
            excludeFilters = @ComponentScan.Filter(
                    type = FilterType.REGEX,
                    pattern = "com\\.example\\.UrlMonitor\\.auth\\..*"))
    @Import({MonitorExceptionHandler.class, MonitorWebMvcTests.TestSecurityConfig.class})
    class MonitorWebMvcTests {

        @TestConfiguration
        static class TestSecurityConfig {
            @Bean
            SecurityFilterChain testSecurityFilterChain(HttpSecurity http) {
                return http
                        .csrf(AbstractHttpConfigurer::disable)
                        .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                        .authorizeHttpRequests(auth -> auth.anyRequest().authenticated())
                        .exceptionHandling(ex -> ex.authenticationEntryPoint(new HttpStatusEntryPoint(HttpStatus.UNAUTHORIZED)))
                        .build();
            }
        }

        @Autowired
        private MockMvc mockMvc;

        private final ObjectMapper objectMapper = JsonMapper.builder().build();

        @MockitoBean
        private MonitorService monitorService;

        @MockitoBean
        private MonitorRequestService monitorRequestService;

        @Test
        void endpointsRequireAuthenticationAndEnforceCrudAndErrorMappings() throws Exception {
            UUID userId = UUID.randomUUID();
            UUID monitorId = UUID.randomUUID();
            UUID requestId = UUID.randomUUID();
            Instant now = Instant.parse("2026-11-28T22:00:00Z");

            // Unauthenticated -> 401, non-UUID principal -> 401
            mockMvc.perform(get("/api/v1/monitors"))
                    .andExpect(status().isUnauthorized());
            mockMvc.perform(get("/api/v1/monitors").with(user("not-a-uuid")))
                    .andExpect(status().isUnauthorized())
                    .andExpect(jsonPath("$.status").value(401));

            // Invalid DTO (@Valid) -> 400 with fieldErrors
            mockMvc.perform(post("/api/v1/monitors")
                            .with(user(userId.toString()))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"name\":\"\",\"url\":\"\"}"))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status").value(400))
                    .andExpect(jsonPath("$.fieldErrors").isArray());

            // POST /api/v1/monitors -> 201 with isActive field
            MonitorResponse monitorResp = new MonitorResponse(
                    monitorId, userId, "Core API", "https://api.example.com", true, now, now);
            when(monitorService.createMonitor(userId, new CreateMonitorRequest("Core API", "https://api.example.com", true)))
                    .thenReturn(monitorResp);

            mockMvc.perform(post("/api/v1/monitors")
                            .with(user(userId.toString()))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(
                                    new CreateMonitorRequest("Core API", "https://api.example.com", true))))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.id").value(monitorId.toString()))
                    .andExpect(jsonPath("$.isActive").value(true));

            // GET /api/v1/monitors -> 200
            when(monitorService.listMonitors(userId)).thenReturn(List.of(monitorResp));
            mockMvc.perform(get("/api/v1/monitors").with(user(userId.toString())))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$[0].name").value("Core API"));

            // GET /api/v1/monitors/{id} -> 403 / 404 / 400
            doThrow(new MonitorAccessDeniedException("Forbidden"))
                    .when(monitorService).getMonitor(userId, monitorId);
            mockMvc.perform(get("/api/v1/monitors/{id}", monitorId).with(user(userId.toString())))
                    .andExpect(status().isForbidden())
                    .andExpect(jsonPath("$.status").value(403));

            doThrow(new MonitorNotFoundException("Missing"))
                    .when(monitorService).getMonitor(userId, monitorId);
            mockMvc.perform(get("/api/v1/monitors/{id}", monitorId).with(user(userId.toString())))
                    .andExpect(status().isNotFound())
                    .andExpect(jsonPath("$.status").value(404));

            mockMvc.perform(get("/api/v1/monitors/not-a-uuid").with(user(userId.toString())))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status").value(400));

            // PUT & DELETE /api/v1/monitors/{id}
            when(monitorService.updateMonitor(userId, monitorId, new UpdateMonitorRequest("Renamed", null, false)))
                    .thenReturn(new MonitorResponse(monitorId, userId, "Renamed", "https://api.example.com", false, now, now));
            mockMvc.perform(put("/api/v1/monitors/{id}", monitorId)
                            .with(user(userId.toString()))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(new UpdateMonitorRequest("Renamed", null, false))))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.isActive").value(false));

            mockMvc.perform(delete("/api/v1/monitors/{id}", monitorId).with(user(userId.toString())))
                    .andExpect(status().isNoContent());

            // POST /api/v1/monitors/{id}/requests -> 201, 409 conflict, 422 validation
            MonitorRequestResponse reqResp = new MonitorRequestResponse(
                    requestId, monitorId, "Login", "/login", "POST", 60, 5000, 200, null, 3, 2,
                    new RequestConfigView(1, List.of(new RequestConfigView.HeaderView("Authorization", "********", true)),
                            null, null, null),
                    1L, now, true, true, List.of("Non-idempotent warning"), now, now);

            when(monitorRequestService.createRequest(any(), any(), any())).thenReturn(reqResp);

            mockMvc.perform(post("/api/v1/monitors/{id}/requests", monitorId)
                            .with(user(userId.toString()))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"name\":\"Login\",\"path\":\"/login\",\"requestMethod\":\"POST\"}"))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.id").value(requestId.toString()))
                    .andExpect(jsonPath("$.isActive").value(true))
                    .andExpect(jsonPath("$.warnings[0]").value("Non-idempotent warning"))
                    .andExpect(jsonPath("$.requestConfig.headers[0].isSecret").value(true))
                    .andExpect(jsonPath("$.requestConfig.headers[0].value").value("********"));

            doThrow(new RequestLimitExceededException("Max 5 requests"))
                    .when(monitorRequestService).createRequest(any(), any(), any());
            mockMvc.perform(post("/api/v1/monitors/{id}/requests", monitorId)
                            .with(user(userId.toString()))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"name\":\"Sixth\"}"))
                    .andExpect(status().isConflict())
                    .andExpect(jsonPath("$.status").value(409));

            doThrow(new MonitorValidationException("Unsupported method"))
                    .when(monitorRequestService).createRequest(any(), any(), any());
            mockMvc.perform(post("/api/v1/monitors/{id}/requests", monitorId)
                            .with(user(userId.toString()))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"name\":\"Bad\",\"requestMethod\":\"TRACE\"}"))
                    .andExpect(status().isUnprocessableContent())
                    .andExpect(jsonPath("$.status").value(422));

            when(monitorRequestService.listRequests(userId, monitorId)).thenReturn(List.of(reqResp));
            mockMvc.perform(get("/api/v1/monitors/{id}/requests", monitorId).with(user(userId.toString())))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$[0].id").value(requestId.toString()));

            when(monitorRequestService.getRequest(userId, monitorId, requestId)).thenReturn(reqResp);
            mockMvc.perform(get("/api/v1/monitors/{id}/requests/{reqId}", monitorId, requestId).with(user(userId.toString())))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.path").value("/login"));

            when(monitorRequestService.updateRequest(any(), any(), any(), any())).thenReturn(reqResp);
            mockMvc.perform(put("/api/v1/monitors/{id}/requests/{reqId}", monitorId, requestId)
                            .with(user(userId.toString()))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"name\":\"Login v2\"}"))
                    .andExpect(status().isOk());

            mockMvc.perform(delete("/api/v1/monitors/{id}/requests/{reqId}", monitorId, requestId).with(user(userId.toString())))
                    .andExpect(status().isNoContent());
        }
    }

    private static MonitorRequest buildRequest(
            UUID monitorId,
            String name,
            boolean active,
            long version,
            Instant anchor) {
        MonitorRequest req = new MonitorRequest();
        req.setId(UUID.randomUUID());
        req.setMonitorId(monitorId);
        req.setName(name);
        req.setPath("/health");
        req.setRequestMethod("GET");
        req.setIntervalSeconds(60);
        req.setTimeoutMs(5000);
        req.setExpectedStatusCode(200);
        req.setFailureThreshold(3);
        req.setRecoveryThreshold(2);
        req.setVersion(version);
        req.setScheduleAnchorAt(anchor);
        req.setActive(active);
        return req;
    }

    private static final class MutableClock extends Clock {
        private final AtomicReference<Instant> current;

        private MutableClock(Instant initial) {
            this.current = new AtomicReference<>(initial);
        }

        void advanceSeconds(long seconds) {
            current.updateAndGet(instant -> instant.plusSeconds(seconds));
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
            return current.get();
        }
    }
}
