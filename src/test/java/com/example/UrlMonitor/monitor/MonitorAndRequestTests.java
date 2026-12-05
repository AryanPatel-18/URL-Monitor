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

import java.lang.reflect.Constructor;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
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
        private AesGcmRequestConfigEncryptor encryptor;
        private MonitorProperties monitorProperties;
        private MutableClock clock;
        private MonitorService monitorService;

        @BeforeEach
        void setUp() {
            monitorRepository = mock(MonitorRepository.class);
            monitorRequestRepository = mock(MonitorRequestRepository.class);
            outboxEventRepository = mock(OutboxEventRepository.class);
            encryptor = new AesGcmRequestConfigEncryptor(1, "1:" + KEY_V1);
            monitorProperties = new MonitorProperties();
            clock = new MutableClock(Instant.parse("2026-11-28T22:00:00Z"));
            monitorService = new MonitorService(
                    monitorRepository,
                    monitorRequestRepository,
                    outboxEventRepository,
                    encryptor,
                    monitorProperties,
                    clock);
        }

        @Test
        void singleAutowiredConstructorAndLegacyDelegationArePreserved() {
            List<Constructor<?>> autowiredMonitorCtors = Arrays.stream(MonitorService.class.getConstructors())
                    .filter(c -> c.isAnnotationPresent(Autowired.class))
                    .toList();
            assertThat(autowiredMonitorCtors).hasSize(1);
            assertThat(autowiredMonitorCtors.getFirst().getParameterCount()).isEqualTo(5);

            List<Constructor<?>> autowiredRequestCtors = Arrays.stream(MonitorRequestService.class.getConstructors())
                    .filter(c -> c.isAnnotationPresent(Autowired.class))
                    .toList();
            assertThat(autowiredRequestCtors).hasSize(1);
            assertThat(autowiredRequestCtors.getFirst().getParameterCount()).isEqualTo(5);

            MonitorService legacy = new MonitorService(
                    monitorRepository, monitorRequestRepository, outboxEventRepository, clock);
            assertThat(legacy).isNotNull();
        }

        @Test
        void createAndOwnershipChecksEnforceValidationAndUserScope() {
            UUID ownerId = UUID.randomUUID();
            UUID otherUserId = UUID.randomUUID();
            UUID monitorId = UUID.randomUUID();

            when(monitorRepository.saveAndFlush(any(Monitor.class))).thenAnswer(inv -> {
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

            when(monitorRepository.saveAndFlush(any(Monitor.class))).thenAnswer(inv -> {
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

        @Test
        void createMonitorWithDefaultsAndInlineEndpointsPersistsAtomicallyAndListMonitorsBatchLoadsChildren() {
            UUID ownerId = UUID.randomUUID();
            UUID monitorId = UUID.randomUUID();
            Instant createdAt = clock.instant();

            when(monitorRepository.saveAndFlush(any(Monitor.class))).thenAnswer(inv -> {
                Monitor m = inv.getArgument(0);
                m.setId(monitorId);
                m.setCreatedAt(createdAt);
                m.setUpdatedAt(createdAt);
                return m;
            });
            when(monitorRequestRepository.saveAllAndFlush(anyList())).thenAnswer(inv -> {
                @SuppressWarnings("unchecked")
                List<MonitorRequest> list = (List<MonitorRequest>) inv.getArgument(0);
                for (MonitorRequest req : list) {
                    req.setId(UUID.randomUUID());
                    req.setCreatedAt(createdAt);
                    req.setUpdatedAt(createdAt);
                }
                return list;
            });

            RequestConfigInput defaultConfig = new RequestConfigInput(
                    1,
                    List.of(new RequestConfigInput.HeaderInput("X-Tenant", "acme", false)),
                    null,
                    new RequestConfigInput.AuthInput(RequestConfig.AuthType.BEARER, "default-bearer-secret", null, null, null, null, null),
                    null
            );

            CreateMonitorRequestDto inheritedEndpoint = new CreateMonitorRequestDto(
                    "Health", "/health", "GET", null, null, 200, null, 3, 2, null, true, null);
            CreateMonitorRequestDto explicitIntervalEndpoint = new CreateMonitorRequestDto(
                    "Metrics", "metrics", "GET", 180, 4000, 200, null, 3, 2, null, true, null);
            CreateMonitorRequestDto optedOutEndpoint = new CreateMonitorRequestDto(
                    "Public", "/public", "HEAD", null, null, 200, null, 3, 2, null, true, false);

            MonitorResponse response = monitorService.createMonitor(
                    ownerId,
                    new CreateMonitorRequest(
                            "Fleet API",
                            "https://fleet.example.com",
                            true,
                            120,
                            3500,
                            defaultConfig,
                            true,
                            List.of(inheritedEndpoint, explicitIntervalEndpoint, optedOutEndpoint)
                    )
            );

            assertThat(response.id()).isEqualTo(monitorId);
            assertThat(response.defaultIntervalSeconds()).isEqualTo(120);
            assertThat(response.defaultTimeoutMs()).isEqualTo(3500);
            assertThat(response.syncScheduleAnchor()).isTrue();
            assertThat(response.sharedAnchorAt()).isEqualTo(createdAt);
            assertThat(response.defaultRequestConfig().auth().maskedCredential()).isEqualTo(RequestConfigView.REDACTED_VALUE);
            assertThat(response.endpoints()).hasSize(3);

            // Child 1: omitted interval/timeout + omitted inheritsMonitorDefaults -> all 3 flags true
            MonitorRequestResponse ep1 = response.endpoints().get(0);
            assertThat(ep1.intervalSeconds()).isEqualTo(120);
            assertThat(ep1.timeoutMs()).isEqualTo(3500);
            assertThat(ep1.inheritsMonitorDefaults()).isTrue();
            assertThat(ep1.inheritsDefaultInterval()).isTrue();
            assertThat(ep1.inheritsDefaultTimeout()).isTrue();
            assertThat(ep1.scheduleAnchorAt()).isEqualTo(createdAt);
            assertThat(ep1.requestConfig().headers()).extracting(RequestConfigView.HeaderView::name).containsExactly("X-Tenant");
            assertThat(ep1.requestConfig().auth().type()).isEqualTo(RequestConfig.AuthType.BEARER);
            assertThat(ep1.requestConfig().auth().maskedCredential()).isEqualTo(RequestConfigView.REDACTED_VALUE);

            // Child 2: explicit interval/timeout + omitted inheritsMonitorDefaults -> inheritsMonitorDefaults=true (Option A)
            MonitorRequestResponse ep2 = response.endpoints().get(1);
            assertThat(ep2.path()).isEqualTo("/metrics");
            assertThat(ep2.intervalSeconds()).isEqualTo(180);
            assertThat(ep2.timeoutMs()).isEqualTo(4000);
            assertThat(ep2.inheritsMonitorDefaults()).isTrue();
            assertThat(ep2.inheritsDefaultInterval()).isFalse();
            assertThat(ep2.inheritsDefaultTimeout()).isFalse();
            assertThat(ep2.scheduleAnchorAt()).isEqualTo(createdAt);

            // Child 3: explicit inheritsMonitorDefaults=false -> all 3 flags false, fallback 60/5000, no default headers/auth
            MonitorRequestResponse ep3 = response.endpoints().get(2);
            assertThat(ep3.intervalSeconds()).isEqualTo(60);
            assertThat(ep3.timeoutMs()).isEqualTo(5000);
            assertThat(ep3.inheritsMonitorDefaults()).isFalse();
            assertThat(ep3.inheritsDefaultInterval()).isFalse();
            assertThat(ep3.inheritsDefaultTimeout()).isFalse();
            assertThat(ep3.requestConfig()).isNull();

            @SuppressWarnings("unchecked")
            ArgumentCaptor<List<OutboxEvent>> outboxCaptor = ArgumentCaptor.forClass(List.class);
            verify(outboxEventRepository).saveAll(outboxCaptor.capture());
            assertThat(outboxCaptor.getValue()).hasSize(3);
            assertThat(outboxCaptor.getValue())
                    .allSatisfy(evt -> assertThat(evt.getPayload().eventType()).isEqualTo(MonitorConfigEventType.REQUEST_CREATED));

            // Cap & duplicate (path, method) validation on createMonitor
            List<CreateMonitorRequestDto> overCap = new ArrayList<>();
            for (int i = 0; i < 21; i++) {
                overCap.add(new CreateMonitorRequestDto("E" + i, "/e" + i, "GET", null, null, 200, null, 3, 2, null, true));
            }
            assertThatThrownBy(() -> monitorService.createMonitor(
                    ownerId,
                    new CreateMonitorRequest("Too Many", "https://fleet.example.com", true, null, null, null, null, overCap)))
                    .isInstanceOf(RequestLimitExceededException.class);

            assertThatThrownBy(() -> monitorService.createMonitor(
                    ownerId,
                    new CreateMonitorRequest(
                            "Duplicate",
                            "https://fleet.example.com",
                            true,
                            null,
                            null,
                            null,
                            null,
                            List.of(
                                    new CreateMonitorRequestDto("A", "health", null, null, null, null, null, null, null, null, true),
                                    new CreateMonitorRequestDto("B", "/health", "get", null, null, null, null, null, null, null, true)
                            ))))
                    .isInstanceOf(MonitorValidationException.class)
                    .hasMessageContaining("Duplicate endpoint");

            // listMonitors skips batch query when empty, and batch-loads when non-empty
            when(monitorRepository.findAllByUserIdOrderByCreatedAtDesc(ownerId)).thenReturn(List.of());
            assertThat(monitorService.listMonitors(ownerId)).isEmpty();
            verify(monitorRequestRepository, never()).findAllByMonitorIdInOrderByCreatedAtAsc(any());

            Monitor m1 = new Monitor(ownerId, "M1", "https://m1.example.com", true);
            m1.setId(monitorId);
            MonitorRequest c1 = buildRequest(monitorId, "Check 1", true, 1L, createdAt);
            when(monitorRepository.findAllByUserIdOrderByCreatedAtDesc(ownerId)).thenReturn(List.of(m1));
            when(monitorRequestRepository.findAllByMonitorIdInOrderByCreatedAtAsc(List.of(monitorId)))
                    .thenReturn(List.of(c1));

            List<MonitorResponse> listed = monitorService.listMonitors(ownerId);
            assertThat(listed).hasSize(1);
            assertThat(listed.getFirst().endpoints()).hasSize(1);
            assertThat(listed.getFirst().endpoints().getFirst().name()).isEqualTo("Check 1");
            verify(monitorRequestRepository).findAllByMonitorIdInOrderByCreatedAtAsc(List.of(monitorId));
        }

        @Test
        void updateMonitorPerformsNonDestructiveUpsertValidationAndSingleBumpConsolidatedOutbox() {
            UUID ownerId = UUID.randomUUID();
            UUID monitorId = UUID.randomUUID();
            Instant t0 = clock.instant();
            Monitor monitor = new Monitor(ownerId, "API", "https://api.example.com", true);
            monitor.setId(monitorId);
            monitor.setDefaultIntervalSeconds(60);
            monitor.setDefaultTimeoutMs(5000);

            MonitorRequest child1 = buildRequest(monitorId, "Health", true, 1L, t0);
            child1.setPath("/health");
            child1.setInheritsMonitorDefaults(true);
            child1.setInheritsDefaultInterval(true);
            child1.setInheritsDefaultTimeout(true);

            MonitorRequest child2Omitted = buildRequest(monitorId, "Status", true, 2L, t0);
            child2Omitted.setPath("/status");
            child2Omitted.setInheritsMonitorDefaults(false);

            when(monitorRepository.findByIdForUpdate(monitorId)).thenReturn(Optional.of(monitor));
            when(monitorRepository.save(any(Monitor.class))).thenAnswer(inv -> inv.getArgument(0));
            when(monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(monitorId))
                    .thenReturn(List.of(child1, child2Omitted));
            when(monitorRequestRepository.saveAllAndFlush(anyList())).thenAnswer(inv -> {
                @SuppressWarnings("unchecked")
                List<MonitorRequest> list = (List<MonitorRequest>) inv.getArgument(0);
                for (MonitorRequest req : list) {
                    req.setId(UUID.randomUUID());
                    req.setCreatedAt(clock.instant());
                    req.setUpdatedAt(clock.instant());
                }
                return list;
            });

            // 1. Reject duplicate id (422)
            assertThatThrownBy(() -> monitorService.updateMonitor(
                    ownerId,
                    monitorId,
                    new UpdateMonitorRequest(
                            null, null, null, null, null, null, null, null, null,
                            List.of(
                                    new UpsertMonitorEndpointDto(child1.getId(), "A", null, null, null, null, null, null, null, null, null, null, null),
                                    new UpsertMonitorEndpointDto(child1.getId(), "B", null, null, null, null, null, null, null, null, null, null, null)
                            ))))
                    .isInstanceOf(MonitorValidationException.class)
                    .hasMessageContaining("Duplicate endpoint id");

            // 2. Reject cross-monitor / unknown id (404)
            UUID foreignId = UUID.randomUUID();
            assertThatThrownBy(() -> monitorService.updateMonitor(
                    ownerId,
                    monitorId,
                    new UpdateMonitorRequest(
                            null, null, null, null, null, null, null, null, null,
                            List.of(new UpsertMonitorEndpointDto(foreignId, "Foreign", null, null, null, null, null, null, null, null, null, null, null)))))
                    .isInstanceOf(MonitorNotFoundException.class);

            // 3. Reject missing-id duplicate (path, method) (422)
            assertThatThrownBy(() -> monitorService.updateMonitor(
                    ownerId,
                    monitorId,
                    new UpdateMonitorRequest(
                            null, null, null, null, null, null, null, null, null,
                            List.of(new UpsertMonitorEndpointDto(null, "Dup", "health", "get", null, null, null, null, null, null, null, null, null)))))
                    .isInstanceOf(MonitorValidationException.class)
                    .hasMessageContaining("Duplicate endpoint");

            // 4. Reject cap overflow (> maxRequestsPerMonitor) (409)
            monitorProperties.setMaxRequestsPerMonitor(2);
            assertThatThrownBy(() -> monitorService.updateMonitor(
                    ownerId,
                    monitorId,
                    new UpdateMonitorRequest(
                            null, null, null, null, null, null, null, null, null,
                            List.of(new UpsertMonitorEndpointDto(null, "Third", "/third", "GET", null, null, null, null, null, null, null, null, null)))))
                    .isInstanceOf(RequestLimitExceededException.class);
            monitorProperties.setMaxRequestsPerMonitor(20);

            // 5. Reject merged header count > 50 (422)
            List<RequestConfigInput.HeaderInput> fiftyOneHeaders = new ArrayList<>();
            for (int i = 0; i < 50; i++) {
                fiftyOneHeaders.add(new RequestConfigInput.HeaderInput("X-Def-" + i, "v", false));
            }
            child1.setRequestConfig(encryptor.encryptForStorage(new RequestConfigInput(
                    1, List.of(new RequestConfigInput.HeaderInput("X-Child-Only", "c", false)), null, null, null)));
            assertThatThrownBy(() -> monitorService.updateMonitor(
                    ownerId,
                    monitorId,
                    new UpdateMonitorRequest(
                            null, null, null, null, null,
                            new RequestConfigInput(1, fiftyOneHeaders, null, null, null),
                            null, null, null, null)))
                    .isInstanceOf(MonitorValidationException.class)
                    .hasMessageContaining("Too many headers");
            child1.setRequestConfig(null);

            // 6. Simultaneous parent pause + defaultIntervalSeconds=180 + defaultRequestConfig + endpoints[] upsert (1 update + 1 create)
            clock.advanceSeconds(120);
            Instant t1 = clock.instant();
            MonitorResponse updated = monitorService.updateMonitor(
                    ownerId,
                    monitorId,
                    new UpdateMonitorRequest(
                            null,
                            null,
                            false,
                            180,
                            3000,
                            new RequestConfigInput(
                                    1,
                                    List.of(new RequestConfigInput.HeaderInput("X-Env", "prod", false)),
                                    null,
                                    null,
                                    null),
                            true,
                            null,
                            null,
                            List.of(
                                    new UpsertMonitorEndpointDto(
                                            child1.getId(), "Health v2", "/healthz", "HEAD", null, null, null, null, null, null, null, null, null),
                                    new UpsertMonitorEndpointDto(
                                            null, "Ready", "/ready", "GET", null, null, 200, null, 3, 2, null, true, null)
                            )
                    )
            );

            // child1 got AT MOST ONE version++ (1 -> 2), child2Omitted aligned anchor via syncScheduleAnchor=true (2 -> 3)
            assertThat(child1.getVersion()).isEqualTo(2L);
            assertThat(child1.getIntervalSeconds()).isEqualTo(180);
            assertThat(child1.getTimeoutMs()).isEqualTo(3000);
            assertThat(child1.getScheduleAnchorAt()).isEqualTo(t1);
            assertThat(child2Omitted.getVersion()).isEqualTo(3L);
            assertThat(child2Omitted.getIntervalSeconds()).isEqualTo(60);
            assertThat(child2Omitted.getScheduleAnchorAt()).isEqualTo(t1);
            assertThat(updated.sharedAnchorAt()).isEqualTo(t1);
            assertThat(updated.endpoints()).hasSize(3);

            @SuppressWarnings("unchecked")
            ArgumentCaptor<List<OutboxEvent>> outboxCaptor = ArgumentCaptor.forClass(List.class);
            verify(outboxEventRepository).saveAll(outboxCaptor.capture());
            // 1 event for child1 (REQUEST_PAUSED), 1 for child2Omitted (REQUEST_PAUSED), 1 for created "Ready" (REQUEST_CREATED)
            assertThat(outboxCaptor.getValue()).hasSize(3);
            assertThat(outboxCaptor.getValue().stream().map(e -> e.getPayload().eventType()).toList())
                    .containsExactlyInAnyOrder(
                            MonitorConfigEventType.REQUEST_PAUSED,
                            MonitorConfigEventType.REQUEST_PAUSED,
                            MonitorConfigEventType.REQUEST_CREATED);

            // 7. Clear defaultIntervalSeconds & defaultTimeoutMs -> inheriting child1 resets to 60 / 5000
            clock.advanceSeconds(60);
            monitorService.updateMonitor(
                    ownerId,
                    monitorId,
                    new UpdateMonitorRequest(null, null, null, null, null, null, null, true, true, null));

            assertThat(monitor.getDefaultIntervalSeconds()).isNull();
            assertThat(monitor.getDefaultTimeoutMs()).isNull();
            assertThat(child1.getIntervalSeconds()).isEqualTo(60);
            assertThat(child1.getTimeoutMs()).isEqualTo(5000);
            assertThat(child1.getVersion()).isEqualTo(3L);
            // syncScheduleAnchor is still true, so interval change pins to sharedAnchorAt (t1)
            assertThat(child1.getScheduleAnchorAt()).isEqualTo(t1);
        }

        @Test
        void rejectsNullEndpointItemsInCreateAndUpdateAndNormalizesLegacyRelativePathsOnDuplicateCheck() {
            UUID ownerId = UUID.randomUUID();
            UUID monitorId = UUID.randomUUID();

            assertThatThrownBy(() -> monitorService.createMonitor(
                    ownerId,
                    new CreateMonitorRequest(
                            "Null Endpoint",
                            "https://api.example.com",
                            true,
                            null,
                            null,
                            null,
                            null,
                            Arrays.asList((CreateMonitorRequestDto) null))))
                    .isInstanceOf(MonitorValidationException.class)
                    .hasMessage("Endpoint item must not be null");

            Monitor monitor = new Monitor(ownerId, "API", "https://api.example.com", true);
            monitor.setId(monitorId);
            MonitorRequest legacyRelativeChild = buildRequest(monitorId, "Legacy", true, 1L, clock.instant());
            legacyRelativeChild.setPath("health");
            legacyRelativeChild.setRequestMethod("get");

            when(monitorRepository.findByIdForUpdate(monitorId)).thenReturn(Optional.of(monitor));
            when(monitorRepository.save(any(Monitor.class))).thenAnswer(inv -> inv.getArgument(0));
            when(monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(monitorId))
                    .thenReturn(List.of(legacyRelativeChild));

            assertThatThrownBy(() -> monitorService.updateMonitor(
                    ownerId,
                    monitorId,
                    new UpdateMonitorRequest(
                            null, null, null, null, null, null, null, null, null,
                            Arrays.asList((UpsertMonitorEndpointDto) null))))
                    .isInstanceOf(MonitorValidationException.class)
                    .hasMessage("Endpoint item must not be null");

            assertThatThrownBy(() -> monitorService.updateMonitor(
                    ownerId,
                    monitorId,
                    new UpdateMonitorRequest(
                            null, null, null, null, null, null, null, null, null,
                            List.of(new UpsertMonitorEndpointDto(
                                    null, "Dup Slash", "/health", "GET",
                                    null, null, null, null, null, null, null, null, null)))))
                    .isInstanceOf(MonitorValidationException.class)
                    .hasMessageContaining("Duplicate endpoint");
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
        void enforcesConfigurableTwentyRequestCapCustomCapAndRejectsUnsupportedMethodsAndUrlsInPath() {
            UUID userId = UUID.randomUUID();
            UUID monitorId = UUID.randomUUID();
            Monitor monitor = new Monitor(userId, "API", "https://api.example.com", true);
            monitor.setId(monitorId);

            when(monitorRepository.findByIdForUpdate(monitorId)).thenReturn(Optional.of(monitor));
            when(monitorRequestRepository.countByMonitorId(monitorId)).thenReturn(20L);

            assertThatThrownBy(() -> service.createRequest(
                    userId,
                    monitorId,
                    new CreateMonitorRequestDto("TwentyFirst", "/twenty-first", "GET", 60, 5000, 200, null, 3, 2, null, true)))
                    .isInstanceOf(RequestLimitExceededException.class)
                    .hasMessageContaining("maximum of 20");

            MonitorProperties customProps = new MonitorProperties();
            customProps.setMaxRequestsPerMonitor(3);
            MonitorRequestService customCapService = new MonitorRequestService(
                    monitorRepository, monitorRequestRepository, outboxEventRepository, encryptor, customProps, clock);
            when(monitorRequestRepository.countByMonitorId(monitorId)).thenReturn(3L);
            assertThatThrownBy(() -> customCapService.createRequest(
                    userId,
                    monitorId,
                    new CreateMonitorRequestDto("Fourth", "/fourth", "GET", 60, 5000, 200, null, 3, 2, null, true)))
                    .isInstanceOf(RequestLimitExceededException.class)
                    .hasMessageContaining("maximum of 3");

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

        @Test
        void createRequestsBatchEnforcesCapDuplicatesAndInheritanceAndMergedRedactedViews() {
            UUID userId = UUID.randomUUID();
            UUID monitorId = UUID.randomUUID();
            Instant sharedAnchor = Instant.parse("2026-11-28T21:00:00Z");
            Monitor monitor = new Monitor(userId, "API", "https://api.example.com", true);
            monitor.setId(monitorId);
            monitor.setDefaultIntervalSeconds(120);
            monitor.setDefaultTimeoutMs(3000);
            monitor.setSyncScheduleAnchor(true);
            monitor.setSharedAnchorAt(sharedAnchor);
            monitor.setDefaultRequestConfig(encryptor.encryptForMonitorDefaults(
                    new RequestConfigInput(
                            1,
                            List.of(
                                    new RequestConfigInput.HeaderInput("X-Default", "def", false),
                                    new RequestConfigInput.HeaderInput("Authorization", "Bearer monitor-secret", true)
                            ),
                            null,
                            new RequestConfigInput.AuthInput(RequestConfig.AuthType.BEARER, "auth-secret", null, null, null, null, null),
                            null
                    ),
                    null
            ));

            MonitorRequest existing = buildRequest(monitorId, "Existing", true, 1L, sharedAnchor);
            existing.setPath("/existing");
            existing.setRequestMethod("GET");

            when(monitorRepository.findByIdForUpdate(monitorId)).thenReturn(Optional.of(monitor));
            when(monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(monitorId)).thenReturn(List.of(existing));
            when(monitorRequestRepository.saveAllAndFlush(anyList())).thenAnswer(inv -> {
                @SuppressWarnings("unchecked")
                List<MonitorRequest> list = (List<MonitorRequest>) inv.getArgument(0);
                for (MonitorRequest req : list) {
                    req.setId(UUID.randomUUID());
                    req.setCreatedAt(clock.instant());
                    req.setUpdatedAt(clock.instant());
                }
                return list;
            });

            // Reject duplicate against existing child (422)
            assertThatThrownBy(() -> service.createRequestsBatch(
                    userId,
                    monitorId,
                    new BatchCreateMonitorRequestsDto(List.of(
                            new CreateMonitorRequestDto("Dup", "existing", "get", null, null, null, null, null, null, null, true)))))
                    .isInstanceOf(MonitorValidationException.class)
                    .hasMessageContaining("Duplicate endpoint");

            // Reject cap overflow (409)
            MonitorProperties customProps = new MonitorProperties();
            customProps.setMaxRequestsPerMonitor(2);
            MonitorRequestService smallCapService = new MonitorRequestService(
                    monitorRepository, monitorRequestRepository, outboxEventRepository, encryptor, customProps, clock);
            assertThatThrownBy(() -> smallCapService.createRequestsBatch(
                    userId,
                    monitorId,
                    new BatchCreateMonitorRequestsDto(List.of(
                            new CreateMonitorRequestDto("A", "/a", "GET", null, null, null, null, null, null, null, true),
                            new CreateMonitorRequestDto("B", "/b", "GET", null, null, null, null, null, null, null, true)))))
                    .isInstanceOf(RequestLimitExceededException.class);

            // Successful batch creation with merged redacted view + syncScheduleAnchor
            List<MonitorRequestResponse> created = service.createRequestsBatch(
                    userId,
                    monitorId,
                    new BatchCreateMonitorRequestsDto(List.of(
                            new CreateMonitorRequestDto("Orders", "/orders", "POST", null, null, 201, null, 3, 2, null, true, null),
                            new CreateMonitorRequestDto("Health", "/health", "GET", 90, 4000, 200, null, 3, 2, null, true, false)
                    )));

            assertThat(created).hasSize(2);
            MonitorRequestResponse orders = created.get(0);
            assertThat(orders.intervalSeconds()).isEqualTo(120);
            assertThat(orders.timeoutMs()).isEqualTo(3000);
            assertThat(orders.scheduleAnchorAt()).isEqualTo(sharedAnchor);
            assertThat(orders.inheritsMonitorDefaults()).isTrue();
            assertThat(orders.inheritsDefaultInterval()).isTrue();
            assertThat(orders.inheritsDefaultTimeout()).isTrue();
            assertThat(orders.requestConfig().headers()).hasSize(2);
            assertThat(orders.requestConfig().headers().get(1).value()).isEqualTo(RequestConfigView.REDACTED_VALUE);
            assertThat(orders.requestConfig().auth().maskedCredential()).isEqualTo(RequestConfigView.REDACTED_VALUE);

            MonitorRequestResponse health = created.get(1);
            assertThat(health.intervalSeconds()).isEqualTo(90);
            assertThat(health.timeoutMs()).isEqualTo(4000);
            assertThat(health.inheritsMonitorDefaults()).isFalse();
            assertThat(health.requestConfig()).isNull();

            verify(outboxEventRepository).saveAll(anyList());
        }

        @Test
        void createRequestsBatchRejectsNullItemsAndTreatsLegacyNoLeadingSlashAsDuplicate() {
            UUID userId = UUID.randomUUID();
            UUID monitorId = UUID.randomUUID();
            Monitor monitor = new Monitor(userId, "API", "https://api.example.com", true);
            monitor.setId(monitorId);

            MonitorRequest legacyExisting = buildRequest(monitorId, "Legacy Health", true, 1L, clock.instant());
            legacyExisting.setPath("health");
            legacyExisting.setRequestMethod("get");

            when(monitorRepository.findByIdForUpdate(monitorId)).thenReturn(Optional.of(monitor));
            when(monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(monitorId))
                    .thenReturn(List.of(legacyExisting));

            assertThatThrownBy(() -> service.createRequestsBatch(
                    userId,
                    monitorId,
                    new BatchCreateMonitorRequestsDto(Arrays.asList((CreateMonitorRequestDto) null))))
                    .isInstanceOf(MonitorValidationException.class)
                    .hasMessage("Endpoint item must not be null");

            assertThatThrownBy(() -> service.createRequestsBatch(
                    userId,
                    monitorId,
                    new BatchCreateMonitorRequestsDto(List.of(
                            new CreateMonitorRequestDto(
                                    "Normalized Dup", "/health", "GET",
                                    null, null, null, null, null, null, null, true)))))
                    .isInstanceOf(MonitorValidationException.class)
                    .hasMessageContaining("Duplicate endpoint");
        }

        @Test
        void updateRequestSupportsInheritanceOptOutSnapBackAndRedactedSecretPreservation() {
            UUID userId = UUID.randomUUID();
            UUID monitorId = UUID.randomUUID();
            UUID requestId = UUID.randomUUID();
            Instant sharedAnchor = Instant.parse("2026-11-28T20:00:00Z");

            Monitor monitor = new Monitor(userId, "API", "https://api.example.com", true);
            monitor.setId(monitorId);
            monitor.setDefaultIntervalSeconds(180);
            monitor.setDefaultTimeoutMs(2500);
            monitor.setSyncScheduleAnchor(true);
            monitor.setSharedAnchorAt(sharedAnchor);
            monitor.setDefaultRequestConfig(encryptor.encryptForMonitorDefaults(
                    new RequestConfigInput(
                            1,
                            List.of(new RequestConfigInput.HeaderInput("X-Default", "from-monitor", false)),
                            null,
                            new RequestConfigInput.AuthInput(RequestConfig.AuthType.BEARER, "monitor-token", null, null, null, null, null),
                            null
                    ),
                    null
            ));

            MonitorRequest req = buildRequest(monitorId, "Orders", true, 1L, sharedAnchor);
            req.setId(requestId);
            req.setIntervalSeconds(180);
            req.setTimeoutMs(2500);
            req.setInheritsMonitorDefaults(true);
            req.setInheritsDefaultInterval(true);
            req.setInheritsDefaultTimeout(true);
            req.setRequestConfig(encryptor.encryptForStorage(new RequestConfigInput(
                    1,
                    List.of(new RequestConfigInput.HeaderInput("X-Api-Key", "child-secret-key", true)),
                    null,
                    null,
                    null
            )));

            when(monitorRepository.findByIdForUpdate(monitorId)).thenReturn(Optional.of(monitor));
            when(monitorRequestRepository.findByIdAndMonitorId(requestId, monitorId)).thenReturn(Optional.of(req));
            when(monitorRequestRepository.save(any(MonitorRequest.class))).thenAnswer(inv -> inv.getArgument(0));

            // 1. While inheriting monitor defaults, updating with "********" preserves child secret header
            //    and keeps child.auth == null (preserving monitor inherited BEARER auth)
            clock.advanceSeconds(30);
            MonitorRequestResponse preservedInherited = service.updateRequest(
                    userId,
                    monitorId,
                    requestId,
                    new UpdateMonitorRequestDto(
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            new RequestConfigInput(
                                    1,
                                    List.of(new RequestConfigInput.HeaderInput("X-Api-Key", RequestConfigView.REDACTED_VALUE, true)),
                                    null,
                                    new RequestConfigInput.AuthInput(RequestConfig.AuthType.BEARER, RequestConfigView.REDACTED_VALUE, null, null, null, null, null),
                                    null
                            ),
                            null,
                            null
                    ));
            assertThat(preservedInherited.inheritsMonitorDefaults()).isTrue();
            assertThat(req.getRequestConfig().auth()).isNull();
            assertThat(preservedInherited.requestConfig().headers()).extracting(RequestConfigView.HeaderView::name)
                    .containsExactly("X-Default", "X-Api-Key");
            assertThat(preservedInherited.requestConfig().auth().type()).isEqualTo(RequestConfig.AuthType.BEARER);
            assertThat(encryptor.decryptForExecution(req.getRequestConfig()).headers().getFirst().value())
                    .isEqualTo("child-secret-key");

            // 2. Opting out (Boolean.FALSE) clears all 3 inherits_* flags keeping materialized 180 / 2500,
            //    preserving child's own "********" header and gating off merged monitor defaults
            clock.advanceSeconds(30);
            MonitorRequestResponse optedOut = service.updateRequest(
                    userId,
                    monitorId,
                    requestId,
                    new UpdateMonitorRequestDto(
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            new RequestConfigInput(
                                    1,
                                    List.of(new RequestConfigInput.HeaderInput("X-Api-Key", RequestConfigView.REDACTED_VALUE, true)),
                                    null,
                                    null,
                                    null
                            ),
                            null,
                            false
                    ));

            assertThat(optedOut.inheritsMonitorDefaults()).isFalse();
            assertThat(optedOut.inheritsDefaultInterval()).isFalse();
            assertThat(optedOut.inheritsDefaultTimeout()).isFalse();
            assertThat(optedOut.intervalSeconds()).isEqualTo(180);
            assertThat(optedOut.timeoutMs()).isEqualTo(2500);
            assertThat(optedOut.requestConfig().headers()).extracting(RequestConfigView.HeaderView::name)
                    .containsExactly("X-Api-Key");
            assertThat(optedOut.requestConfig().auth()).isNull();
            assertThat(encryptor.decryptForExecution(req.getRequestConfig()).headers().getFirst().value())
                    .isEqualTo("child-secret-key");

            // 3. Explicit intervalSeconds=90 while monitor default=180; then Boolean.TRUE snaps omitted timeoutMs and intervalSeconds back to defaults
            req.setIntervalSeconds(90);
            req.setTimeoutMs(7000);
            clock.advanceSeconds(30);
            MonitorRequestResponse snappedBack = service.updateRequest(
                    userId,
                    monitorId,
                    requestId,
                    new UpdateMonitorRequestDto(
                            null, null, null, null, null, null, null, null, null, null, null, true));

            assertThat(snappedBack.inheritsMonitorDefaults()).isTrue();
            assertThat(snappedBack.inheritsDefaultInterval()).isTrue();
            assertThat(snappedBack.inheritsDefaultTimeout()).isTrue();
            assertThat(snappedBack.intervalSeconds()).isEqualTo(180);
            assertThat(snappedBack.timeoutMs()).isEqualTo(2500);
            // Interval changed 90 -> 180 while syncScheduleAnchor=true, so anchor pins to sharedAnchor
            assertThat(snappedBack.scheduleAnchorAt()).isEqualTo(sharedAnchor);
            assertThat(snappedBack.requestConfig().headers()).extracting(RequestConfigView.HeaderView::name)
                    .containsExactly("X-Default", "X-Api-Key");
            assertThat(snappedBack.requestConfig().auth().type()).isEqualTo(RequestConfig.AuthType.BEARER);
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

        @MockitoBean
        private MonitorTestAllService monitorTestAllService;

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

            doThrow(new RequestLimitExceededException("Max 20 requests"))
                    .when(monitorRequestService).createRequest(any(), any(), any());
            mockMvc.perform(post("/api/v1/monitors/{id}/requests", monitorId)
                            .with(user(userId.toString()))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"name\":\"TwentyFirst\"}"))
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

            // POST /api/v1/monitors/{id}/requests/batch -> 201, 400 (empty), 409 (cap overflow)
            when(monitorRequestService.createRequestsBatch(any(), any(), any())).thenReturn(List.of(reqResp));
            mockMvc.perform(post("/api/v1/monitors/{id}/requests/batch", monitorId)
                            .with(user(userId.toString()))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"endpoints\":[{\"name\":\"Login\",\"path\":\"/login\",\"requestMethod\":\"POST\"}]}"))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$[0].id").value(requestId.toString()));

            mockMvc.perform(post("/api/v1/monitors/{id}/requests/batch", monitorId)
                            .with(user(userId.toString()))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"endpoints\":[]}"))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status").value(400));

            doThrow(new RequestLimitExceededException("Max 20 requests"))
                    .when(monitorRequestService).createRequestsBatch(any(), any(), any());
            mockMvc.perform(post("/api/v1/monitors/{id}/requests/batch", monitorId)
                            .with(user(userId.toString()))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"endpoints\":[{\"name\":\"Overflow\",\"path\":\"/overflow\"}]}"))
                    .andExpect(status().isConflict())
                    .andExpect(jsonPath("$.status").value(409));

            // Null element inside endpoints[] -> 400 Bad Request across POST/PUT monitor and POST batch (WR-01)
            org.mockito.Mockito.reset(monitorService, monitorRequestService);
            mockMvc.perform(post("/api/v1/monitors")
                            .with(user(userId.toString()))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"name\":\"Core API\",\"url\":\"https://api.example.com\",\"endpoints\":[null]}"))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status").value(400))
                    .andExpect(jsonPath("$.fieldErrors").isArray());

            mockMvc.perform(put("/api/v1/monitors/{id}", monitorId)
                            .with(user(userId.toString()))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"endpoints\":[null]}"))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status").value(400))
                    .andExpect(jsonPath("$.fieldErrors").isArray());

            mockMvc.perform(post("/api/v1/monitors/{id}/requests/batch", monitorId)
                            .with(user(userId.toString()))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"endpoints\":[null]}"))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status").value(400))
                    .andExpect(jsonPath("$.fieldErrors").isArray());

            verify(monitorService, never()).createMonitor(any(), any());
            verify(monitorService, never()).updateMonitor(any(), any(), any());
            verify(monitorRequestService, never()).createRequestsBatch(any(), any(), any());
        }

        @Test
        void testAllEndpointsEnforcesAuthOwnershipDefaultsAndIncludeInactiveParam() throws Exception {
            UUID userId = UUID.randomUUID();
            UUID monitorId = UUID.randomUUID();
            UUID requestId = UUID.randomUUID();
            Instant now = Instant.parse("2026-11-28T22:00:00Z");

            // Unauthenticated & invalid principal -> 401
            mockMvc.perform(post("/api/v1/monitors/{id}/test-all", monitorId))
                    .andExpect(status().isUnauthorized());
            mockMvc.perform(post("/api/v1/monitors/{id}/test-all", monitorId).with(user("not-a-uuid")))
                    .andExpect(status().isUnauthorized())
                    .andExpect(jsonPath("$.status").value(401));

            // Ownership denial -> 403
            doThrow(new MonitorAccessDeniedException("Forbidden"))
                    .when(monitorTestAllService).testAll(userId, monitorId, false);
            mockMvc.perform(post("/api/v1/monitors/{id}/test-all", monitorId).with(user(userId.toString())))
                    .andExpect(status().isForbidden())
                    .andExpect(jsonPath("$.status").value(403));

            // Missing monitor -> 404
            doThrow(new MonitorNotFoundException("Missing"))
                    .when(monitorTestAllService).testAll(userId, monitorId, false);
            mockMvc.perform(post("/api/v1/monitors/{id}/test-all", monitorId).with(user(userId.toString())))
                    .andExpect(status().isNotFound())
                    .andExpect(jsonPath("$.status").value(404));

            // Default includeInactive=false -> 200 OK JSON
            MonitorTestAllResponse defaultResp = new MonitorTestAllResponse(
                    monitorId,
                    now,
                    1,
                    1,
                    0,
                    List.of(new MonitorTestAllResponse.EndpointTestResult(
                            requestId,
                            "Health",
                            "/health",
                            "GET",
                            true,
                            200,
                            37L,
                            null,
                            null,
                            List.of()
                    ))
            );
            org.mockito.Mockito.reset(monitorTestAllService);
            when(monitorTestAllService.testAll(userId, monitorId, false)).thenReturn(defaultResp);

            mockMvc.perform(post("/api/v1/monitors/{id}/test-all", monitorId).with(user(userId.toString())))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.monitorId").value(monitorId.toString()))
                    .andExpect(jsonPath("$.totalEndpoints").value(1))
                    .andExpect(jsonPath("$.passedCount").value(1))
                    .andExpect(jsonPath("$.failedCount").value(0))
                    .andExpect(jsonPath("$.results[0].monitorRequestId").value(requestId.toString()))
                    .andExpect(jsonPath("$.results[0].isSuccess").value(true))
                    .andExpect(jsonPath("$.results[0].httpStatusCode").value(200));

            verify(monitorTestAllService).testAll(userId, monitorId, false);

            // Explicit ?includeInactive=true -> 200 OK JSON
            UUID inactiveId = UUID.randomUUID();
            MonitorTestAllResponse includeInactiveResp = new MonitorTestAllResponse(
                    monitorId,
                    now,
                    2,
                    1,
                    1,
                    List.of(
                            new MonitorTestAllResponse.EndpointTestResult(
                                    requestId, "Health", "/health", "GET", true, 200, 37L, null, null, List.of()),
                            new MonitorTestAllResponse.EndpointTestResult(
                                    inactiveId, "Create Order", "/orders", "POST", false, 500, 82L,
                                    "HTTP_5XX", "Server error", List.of("Non-idempotent method warning"))
                    )
            );
            when(monitorTestAllService.testAll(userId, monitorId, true)).thenReturn(includeInactiveResp);

            mockMvc.perform(post("/api/v1/monitors/{id}/test-all", monitorId)
                            .param("includeInactive", "true")
                            .with(user(userId.toString())))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.totalEndpoints").value(2))
                    .andExpect(jsonPath("$.passedCount").value(1))
                    .andExpect(jsonPath("$.failedCount").value(1))
                    .andExpect(jsonPath("$.results[1].monitorRequestId").value(inactiveId.toString()))
                    .andExpect(jsonPath("$.results[1].isSuccess").value(false))
                    .andExpect(jsonPath("$.results[1].warnings[0]").value("Non-idempotent method warning"));

            verify(monitorTestAllService).testAll(userId, monitorId, true);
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
