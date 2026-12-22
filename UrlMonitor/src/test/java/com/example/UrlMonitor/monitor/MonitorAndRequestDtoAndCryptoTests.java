package com.example.UrlMonitor.monitor;

import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import jakarta.validation.ValidatorFactory;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MonitorAndRequestDtoAndCryptoTests {

    private static final String KEY_V1 = Base64.getEncoder()
            .encodeToString("0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8));

    private final AesGcmRequestConfigEncryptor encryptor =
            new AesGcmRequestConfigEncryptor(1, "1:" + KEY_V1);

    @Nested
    class CryptoContractTests {

        @Test
        void encryptForStorageDistinguishesOmittedAuthNullFromExplicitAuthTypeNone() {
            RequestConfig omittedAuth = encryptor.encryptForStorage(new RequestConfigInput(
                    1,
                    List.of(new RequestConfigInput.HeaderInput("Accept", "application/json", false)),
                    null,
                    null,
                    null
            ));
            assertThat(omittedAuth.auth()).isNull();

            RequestConfig nullTypeAuth = encryptor.encryptForStorage(new RequestConfigInput(
                    1,
                    List.of(),
                    null,
                    new RequestConfigInput.AuthInput(null, null, null, null, null, null, null),
                    null
            ));
            assertThat(nullTypeAuth.auth()).isNull();

            RequestConfig explicitNoneAuth = encryptor.encryptForStorage(new RequestConfigInput(
                    1,
                    List.of(),
                    null,
                    new RequestConfigInput.AuthInput(
                            RequestConfig.AuthType.NONE, null, null, null, null, null, null),
                    null
            ));
            assertThat(explicitNoneAuth.auth()).isNotNull();
            assertThat(explicitNoneAuth.auth().type()).isEqualTo(RequestConfig.AuthType.NONE);
        }

        @Test
        void encryptForStorageRejectsRedactedPlaceholderOnNewSecrets() {
            String redacted = RequestConfigView.REDACTED_VALUE;

            // Auto-secret header
            assertThatThrownBy(() -> encryptor.encryptForStorage(new RequestConfigInput(
                    1,
                    List.of(new RequestConfigInput.HeaderInput("Authorization", redacted, false)),
                    null, null, null
            ))).isInstanceOf(MonitorValidationException.class);

            // Explicit secret header
            assertThatThrownBy(() -> encryptor.encryptForStorage(new RequestConfigInput(
                    1,
                    List.of(new RequestConfigInput.HeaderInput("X-Custom-Secret", redacted, true)),
                    null, null, null
            ))).isInstanceOf(MonitorValidationException.class);

            // Secret body
            assertThatThrownBy(() -> encryptor.encryptForStorage(new RequestConfigInput(
                    1,
                    List.of(),
                    new RequestConfigInput.BodyInput("application/json", redacted, true),
                    null, null
            ))).isInstanceOf(MonitorValidationException.class);

            // BEARER token
            assertThatThrownBy(() -> encryptor.encryptForStorage(new RequestConfigInput(
                    1,
                    List.of(),
                    null,
                    new RequestConfigInput.AuthInput(
                            RequestConfig.AuthType.BEARER, redacted, null, null, null, null, null),
                    null
            ))).isInstanceOf(MonitorValidationException.class);

            // BASIC username and password
            assertThatThrownBy(() -> encryptor.encryptForStorage(new RequestConfigInput(
                    1,
                    List.of(),
                    null,
                    new RequestConfigInput.AuthInput(
                            RequestConfig.AuthType.BASIC, null, redacted, "real-pass", null, null, null),
                    null
            ))).isInstanceOf(MonitorValidationException.class);

            assertThatThrownBy(() -> encryptor.encryptForStorage(new RequestConfigInput(
                    1,
                    List.of(),
                    null,
                    new RequestConfigInput.AuthInput(
                            RequestConfig.AuthType.BASIC, null, "real-user", redacted, null, null, null),
                    null
            ))).isInstanceOf(MonitorValidationException.class);

            // API_KEY value
            assertThatThrownBy(() -> encryptor.encryptForStorage(new RequestConfigInput(
                    1,
                    List.of(),
                    null,
                    new RequestConfigInput.AuthInput(
                            RequestConfig.AuthType.API_KEY, null, null, null,
                            "X-Partner-Key", RequestConfig.ApiKeyLocation.HEADER, redacted),
                    null
            ))).isInstanceOf(MonitorValidationException.class);
        }

        @Test
        void encryptForUpdatePreservesSecretsHandlesInheritedPassThroughAndRejectsMixedOrNewPlaceholders() {
            String redacted = RequestConfigView.REDACTED_VALUE;

            // 1. Existing BASIC auth + secret header + secret body -> preserve unchanged envelopes
            RequestConfig existingBasic = encryptor.encryptForStorage(new RequestConfigInput(
                    1,
                    List.of(new RequestConfigInput.HeaderInput("X-Api-Key", "hdr-secret-1", false)),
                    new RequestConfigInput.BodyInput("application/json", "{\"pin\":1234}", true),
                    new RequestConfigInput.AuthInput(
                            RequestConfig.AuthType.BASIC, null, "svc-user", "svc-pass", null, null, null),
                    null
            ));

            // Update password only while echoing redacted username/header/body
            RequestConfig updatedPassword = encryptor.encryptForUpdate(
                    new RequestConfigInput(
                            1,
                            List.of(new RequestConfigInput.HeaderInput("x-api-key", redacted, true)),
                            new RequestConfigInput.BodyInput("application/json", redacted, true),
                            new RequestConfigInput.AuthInput(
                                    RequestConfig.AuthType.BASIC, null, redacted, "new-svc-pass", null, null, null),
                            null
                    ),
                    existingBasic,
                    null
            );

            assertThat(updatedPassword.headers()).hasSize(1);
            assertThat(updatedPassword.headers().getFirst().encryptedValue())
                    .isEqualTo(existingBasic.headers().getFirst().encryptedValue());
            assertThat(updatedPassword.body().encryptedContent())
                    .isEqualTo(existingBasic.body().encryptedContent());
            assertThat(updatedPassword.auth().username())
                    .isEqualTo(existingBasic.auth().username());
            assertThat(updatedPassword.auth().password())
                    .isNotEqualTo(existingBasic.auth().password());

            DecryptedRequestConfig decryptedUpdatedPass = encryptor.decryptForExecution(updatedPassword);
            assertThat(decryptedUpdatedPass.headers().getFirst().value()).isEqualTo("hdr-secret-1");
            assertThat(decryptedUpdatedPass.body().content()).isEqualTo("{\"pin\":1234}");
            assertThat(decryptedUpdatedPass.auth().username()).isEqualTo("svc-user");
            assertThat(decryptedUpdatedPass.auth().password()).isEqualTo("new-svc-pass");

            // Update username while sending password = "********"
            RequestConfig updatedUsername = encryptor.encryptForUpdate(
                    new RequestConfigInput(
                            1,
                            List.of(),
                            null,
                            new RequestConfigInput.AuthInput(
                                    RequestConfig.AuthType.BASIC, null, "new-svc-user", redacted, null, null, null),
                            null
                    ),
                    existingBasic,
                    null
            );
            DecryptedRequestConfig decryptedUpdatedUser = encryptor.decryptForExecution(updatedUsername);
            assertThat(decryptedUpdatedUser.auth().username()).isEqualTo("new-svc-user");
            assertThat(decryptedUpdatedUser.auth().password()).isEqualTo("svc-pass");

            // 2. Existing BEARER and API_KEY preserve envelopes on "********" / null
            RequestConfig existingBearer = encryptor.encryptForStorage(new RequestConfigInput(
                    1, List.of(), null,
                    new RequestConfigInput.AuthInput(
                            RequestConfig.AuthType.BEARER, "bearer-secret", null, null, null, null, null),
                    null
            ));
            RequestConfig preservedBearer = encryptor.encryptForUpdate(
                    new RequestConfigInput(1, List.of(), null,
                            new RequestConfigInput.AuthInput(
                                    RequestConfig.AuthType.BEARER, redacted, null, null, null, null, null),
                            null),
                    existingBearer,
                    null
            );
            assertThat(preservedBearer.auth().token()).isEqualTo(existingBearer.auth().token());

            RequestConfig existingApiKey = encryptor.encryptForStorage(new RequestConfigInput(
                    1, List.of(), null,
                    new RequestConfigInput.AuthInput(
                            RequestConfig.AuthType.API_KEY, null, null, null,
                            "X-Key", RequestConfig.ApiKeyLocation.QUERY, "key-secret"),
                    null
            ));
            RequestConfig preservedApiKey = encryptor.encryptForUpdate(
                    new RequestConfigInput(1, List.of(), null,
                            new RequestConfigInput.AuthInput(
                                    RequestConfig.AuthType.API_KEY, null, null, null,
                                    "X-Key", RequestConfig.ApiKeyLocation.QUERY, null),
                            null),
                    existingApiKey,
                    null
            );
            assertThat(preservedApiKey.auth().apiKeyValue()).isEqualTo(existingApiKey.auth().apiKeyValue());

            // 3. Inherited monitor defaults pass-through when child had no auth/secret header
            RequestConfig monitorDefaults = encryptor.encryptForMonitorDefaults(new RequestConfigInput(
                    1,
                    List.of(new RequestConfigInput.HeaderInput("Authorization", "Bearer default-hdr", true)),
                    null,
                    new RequestConfigInput.AuthInput(
                            RequestConfig.AuthType.BASIC, null, "def-user", "def-pass", null, null, null),
                    null
            ), null);

            RequestConfig childInheritingEcho = encryptor.encryptForUpdate(
                    new RequestConfigInput(
                            1,
                            List.of(
                                    new RequestConfigInput.HeaderInput("Authorization", redacted, true),
                                    new RequestConfigInput.HeaderInput("X-Trace", "123", false)
                            ),
                            null,
                            new RequestConfigInput.AuthInput(
                                    RequestConfig.AuthType.BASIC, null, redacted, redacted, null, null, null),
                            null
                    ),
                    null,
                    monitorDefaults
            );
            assertThat(childInheritingEcho.auth()).isNull();
            assertThat(childInheritingEcho.headers()).extracting(RequestConfig.HeaderEntry::name)
                    .containsExactly("X-Trace");

            // 4. Mixed plaintext + "********" when child lacks matching auth MUST throw 422
            assertThatThrownBy(() -> encryptor.encryptForUpdate(
                    new RequestConfigInput(
                            1,
                            List.of(),
                            null,
                            new RequestConfigInput.AuthInput(
                                    RequestConfig.AuthType.BASIC, null, "new-user", redacted, null, null, null),
                            null
                    ),
                    null,
                    monitorDefaults
            )).isInstanceOf(MonitorValidationException.class);

            assertThatThrownBy(() -> encryptor.encryptForUpdate(
                    new RequestConfigInput(
                            1,
                            List.of(),
                            null,
                            new RequestConfigInput.AuthInput(
                                    RequestConfig.AuthType.BASIC, null, redacted, "new-pass", null, null, null),
                            null
                    ),
                    null,
                    monitorDefaults
            )).isInstanceOf(MonitorValidationException.class);

            // 5. Rejects "********" on brand-new secret header, brand-new secret body, and switched AuthType
            assertThatThrownBy(() -> encryptor.encryptForUpdate(
                    new RequestConfigInput(
                            1,
                            List.of(new RequestConfigInput.HeaderInput("X-New-Secret", redacted, true)),
                            null, null, null
                    ),
                    existingBasic,
                    null
            )).isInstanceOf(MonitorValidationException.class);

            assertThatThrownBy(() -> encryptor.encryptForUpdate(
                    new RequestConfigInput(
                            1,
                            List.of(),
                            new RequestConfigInput.BodyInput("application/json", redacted, true),
                            null, null
                    ),
                    existingBearer,
                    null
            )).isInstanceOf(MonitorValidationException.class);

            assertThatThrownBy(() -> encryptor.encryptForUpdate(
                    new RequestConfigInput(
                            1,
                            List.of(),
                            null,
                            new RequestConfigInput.AuthInput(
                                    RequestConfig.AuthType.BASIC, null, redacted, redacted, null, null, null),
                            null
                    ),
                    existingBearer,
                    monitorDefaults
            )).isInstanceOf(MonitorValidationException.class);

            // 6. AuthType.NONE clears existing BEARER auth and preserves NONE on update
            RequestConfig clearedToNone = encryptor.encryptForUpdate(
                    new RequestConfigInput(
                            1,
                            List.of(),
                            null,
                            new RequestConfigInput.AuthInput(
                                    RequestConfig.AuthType.NONE, null, null, null, null, null, null),
                            null
                    ),
                    existingBearer,
                    null
            );
            assertThat(clearedToNone.auth()).isNotNull();
            assertThat(clearedToNone.auth().type()).isEqualTo(RequestConfig.AuthType.NONE);

            RequestConfig preservedNone = encryptor.encryptForUpdate(
                    new RequestConfigInput(
                            1,
                            List.of(),
                            null,
                            new RequestConfigInput.AuthInput(
                                    RequestConfig.AuthType.NONE, null, null, null, null, null, null),
                            null
                    ),
                    clearedToNone,
                    null
            );
            assertThat(preservedNone.auth()).isNotNull();
            assertThat(preservedNone.auth().type()).isEqualTo(RequestConfig.AuthType.NONE);
        }

        @Test
        void encryptForMonitorDefaultsRejectsBodyAndAssertionsPreservesSecretsAndClearsAuthOnNoneOrNull() {
            String redacted = RequestConfigView.REDACTED_VALUE;

            // Rejects body
            assertThatThrownBy(() -> encryptor.encryptForMonitorDefaults(new RequestConfigInput(
                    1,
                    List.of(),
                    new RequestConfigInput.BodyInput("application/json", "{}", false),
                    null,
                    null
            ), null)).isInstanceOf(MonitorValidationException.class);

            // Rejects assertions
            assertThatThrownBy(() -> encryptor.encryptForMonitorDefaults(new RequestConfigInput(
                    1,
                    List.of(),
                    null,
                    null,
                    new RequestConfig.AssertionsConfig(List.of(200), null, null, null)
            ), null)).isInstanceOf(MonitorValidationException.class);

            // Create defaults with secret header + BEARER auth
            RequestConfig created = encryptor.encryptForMonitorDefaults(new RequestConfigInput(
                    1,
                    List.of(new RequestConfigInput.HeaderInput("X-Api-Key", "def-secret-hdr", true)),
                    null,
                    new RequestConfigInput.AuthInput(
                            RequestConfig.AuthType.BEARER, "def-bearer", null, null, null, null, null),
                    null
            ), null);
            assertThat(created.headers()).hasSize(1);
            assertThat(created.auth().type()).isEqualTo(RequestConfig.AuthType.BEARER);

            // Preserve "********" on defaults update
            RequestConfig updated = encryptor.encryptForMonitorDefaults(new RequestConfigInput(
                    1,
                    List.of(new RequestConfigInput.HeaderInput("X-Api-Key", redacted, true)),
                    null,
                    new RequestConfigInput.AuthInput(
                            RequestConfig.AuthType.BEARER, redacted, null, null, null, null, null),
                    null
            ), created);
            assertThat(updated.headers().getFirst().encryptedValue())
                    .isEqualTo(created.headers().getFirst().encryptedValue());
            assertThat(updated.auth().token()).isEqualTo(created.auth().token());

            // AuthType.NONE or null clears default auth to null
            RequestConfig clearedByNone = encryptor.encryptForMonitorDefaults(new RequestConfigInput(
                    1,
                    List.of(),
                    null,
                    new RequestConfigInput.AuthInput(
                            RequestConfig.AuthType.NONE, null, null, null, null, null, null),
                    null
            ), updated);
            assertThat(clearedByNone.auth()).isNull();

            RequestConfig clearedByNull = encryptor.encryptForMonitorDefaults(new RequestConfigInput(
                    1,
                    List.of(),
                    null,
                    null,
                    null
            ), updated);
            assertThat(clearedByNull.auth()).isNull();
        }
    }

    @Nested
    class DtoContractTests {

        private final ObjectMapper objectMapper = JsonMapper.builder().build();

        @Test
        void legacyConstructorsMatchJacksonPayloadsOmittingNewFields() {
            CreateMonitorRequest legacyCreateMonitor =
                    new CreateMonitorRequest("Core API", "https://api.example.com", true);
            CreateMonitorRequest deserializedCreateMonitor = objectMapper.readValue(
                    "{\"name\":\"Core API\",\"url\":\"https://api.example.com\",\"isActive\":true}",
                    CreateMonitorRequest.class);
            assertThat(deserializedCreateMonitor).isEqualTo(legacyCreateMonitor);

            UpdateMonitorRequest legacyUpdateMonitor =
                    new UpdateMonitorRequest("Renamed", null, false);
            UpdateMonitorRequest deserializedUpdateMonitor = objectMapper.readValue(
                    "{\"name\":\"Renamed\",\"isActive\":false}",
                    UpdateMonitorRequest.class);
            assertThat(deserializedUpdateMonitor).isEqualTo(legacyUpdateMonitor);

            CreateMonitorRequestDto legacyCreateReq = new CreateMonitorRequestDto(
                    "Health", "/health", "GET", 60, 5000, 200, 300, 3, 2, null, true);
            CreateMonitorRequestDto deserializedCreateReq = objectMapper.readValue(
                    "{\"name\":\"Health\",\"path\":\"/health\",\"requestMethod\":\"GET\","
                            + "\"intervalSeconds\":60,\"timeoutMs\":5000,\"expectedStatusCode\":200,"
                            + "\"expectedResponseTimeMs\":300,\"failureThreshold\":3,\"recoveryThreshold\":2,"
                            + "\"isActive\":true}",
                    CreateMonitorRequestDto.class);
            assertThat(deserializedCreateReq).isEqualTo(legacyCreateReq);

            UpdateMonitorRequestDto legacyUpdateReq = new UpdateMonitorRequestDto(
                    "Health v2", "/healthz", "HEAD", 120, 4000, 204, 250, 2, 1, null, false);
            UpdateMonitorRequestDto deserializedUpdateReq = objectMapper.readValue(
                    "{\"name\":\"Health v2\",\"path\":\"/healthz\",\"requestMethod\":\"HEAD\","
                            + "\"intervalSeconds\":120,\"timeoutMs\":4000,\"expectedStatusCode\":204,"
                            + "\"expectedResponseTimeMs\":250,\"failureThreshold\":2,\"recoveryThreshold\":1,"
                            + "\"isActive\":false}",
                    UpdateMonitorRequestDto.class);
            assertThat(deserializedUpdateReq).isEqualTo(legacyUpdateReq);
        }

        @Test
        void jacksonDeserializesEndpointsAndRequestsAliasesActiveAndInheritsMonitorDefaults() {
            String createWithRequestsAlias = """
                    {
                      "name": "Payments",
                      "url": "https://pay.example.com",
                      "active": true,
                      "defaultIntervalSeconds": 120,
                      "defaultTimeoutMs": 4000,
                      "syncScheduleAnchor": true,
                      "requests": [
                        {
                          "name": "Charge",
                          "path": "/charge",
                          "requestMethod": "POST",
                          "active": false,
                          "inheritsMonitorDefaults": true
                        }
                      ]
                    }
                    """;
            CreateMonitorRequest createFromAlias =
                    objectMapper.readValue(createWithRequestsAlias, CreateMonitorRequest.class);
            assertThat(createFromAlias.isActive()).isTrue();
            assertThat(createFromAlias.defaultIntervalSeconds()).isEqualTo(120);
            assertThat(createFromAlias.defaultTimeoutMs()).isEqualTo(4000);
            assertThat(createFromAlias.syncScheduleAnchor()).isTrue();
            assertThat(createFromAlias.endpoints()).hasSize(1);
            assertThat(createFromAlias.endpoints().getFirst().isActive()).isFalse();
            assertThat(createFromAlias.endpoints().getFirst().inheritsMonitorDefaults()).isTrue();

            UUID endpointId = UUID.randomUUID();
            String updateWithEndpoints = """
                    {
                      "name": "Payments v2",
                      "clearDefaultIntervalSeconds": true,
                      "clearDefaultTimeoutMs": false,
                      "requests": [
                        {
                          "id": "%s",
                          "name": "Charge v2",
                          "active": true,
                          "inheritsMonitorDefaults": false
                        }
                      ]
                    }
                    """.formatted(endpointId);
            UpdateMonitorRequest updateFromAlias =
                    objectMapper.readValue(updateWithEndpoints, UpdateMonitorRequest.class);
            assertThat(updateFromAlias.clearDefaultIntervalSeconds()).isTrue();
            assertThat(updateFromAlias.clearDefaultTimeoutMs()).isFalse();
            assertThat(updateFromAlias.endpoints()).hasSize(1);
            assertThat(updateFromAlias.endpoints().getFirst().id()).isEqualTo(endpointId);
            assertThat(updateFromAlias.endpoints().getFirst().isActive()).isTrue();
            assertThat(updateFromAlias.endpoints().getFirst().inheritsMonitorDefaults()).isFalse();

            BatchCreateMonitorRequestsDto batchFromEndpoints = objectMapper.readValue(
                    "{\"endpoints\":[{\"name\":\"A\",\"inheritsMonitorDefaults\":true}]}",
                    BatchCreateMonitorRequestsDto.class);
            BatchCreateMonitorRequestsDto batchFromRequests = objectMapper.readValue(
                    "{\"requests\":[{\"name\":\"A\",\"inheritsMonitorDefaults\":true}]}",
                    BatchCreateMonitorRequestsDto.class);
            assertThat(batchFromEndpoints).isEqualTo(batchFromRequests);
            assertThat(batchFromEndpoints.endpoints()).hasSize(1);
            assertThat(batchFromEndpoints.endpoints().getFirst().inheritsMonitorDefaults()).isTrue();
        }

        @Test
        void beanValidationCascadesAndToStringRedactsAllSecrets() {
            try (ValidatorFactory factory = Validation.buildDefaultValidatorFactory()) {
                Validator validator = factory.getValidator();

                Set<ConstraintViolation<BatchCreateMonitorRequestsDto>> emptyBatchViolations =
                        validator.validate(new BatchCreateMonitorRequestsDto(List.of()));
                assertThat(emptyBatchViolations).isNotEmpty();

                CreateMonitorRequest nestedInvalidCreate = new CreateMonitorRequest(
                        "Core",
                        "https://api.example.com",
                        true,
                        null,
                        null,
                        null,
                        null,
                        List.of(new CreateMonitorRequestDto(
                                "", "/ok", "GET", 60, 5000, 200, null, 3, 2, null, true))
                );
                Set<ConstraintViolation<CreateMonitorRequest>> nestedCreateViolations =
                        validator.validate(nestedInvalidCreate);
                assertThat(nestedCreateViolations)
                        .anyMatch(v -> v.getPropertyPath().toString().contains("endpoints[0].name"));

                UpdateMonitorRequest nestedInvalidUpsert = new UpdateMonitorRequest(
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        List.of(new UpsertMonitorEndpointDto(
                                UUID.randomUUID(),
                                "x".repeat(256),
                                "p".repeat(2049),
                                null, null, null, null, null, null, null, null, null, null))
                );
                Set<ConstraintViolation<UpdateMonitorRequest>> nestedUpsertViolations =
                        validator.validate(nestedInvalidUpsert);
                assertThat(nestedUpsertViolations)
                        .anyMatch(v -> v.getPropertyPath().toString().contains("endpoints[0].name"))
                        .anyMatch(v -> v.getPropertyPath().toString().contains("endpoints[0].path"));

                Set<ConstraintViolation<CreateMonitorRequest>> nullCreateElementViolations =
                        validator.validate(new CreateMonitorRequest(
                                "Core", "https://api.example.com", true, null, null, null, null,
                                Arrays.asList((CreateMonitorRequestDto) null)));
                assertThat(nullCreateElementViolations)
                        .anyMatch(v -> v.getPropertyPath().toString().contains("endpoints[0]")
                                && "Endpoint item must not be null".equals(v.getMessage()));

                Set<ConstraintViolation<UpdateMonitorRequest>> nullUpdateElementViolations =
                        validator.validate(new UpdateMonitorRequest(
                                null, null, null, null, null, null, null, null, null,
                                Arrays.asList((UpsertMonitorEndpointDto) null)));
                assertThat(nullUpdateElementViolations)
                        .anyMatch(v -> v.getPropertyPath().toString().contains("endpoints[0]")
                                && "Endpoint item must not be null".equals(v.getMessage()));

                Set<ConstraintViolation<BatchCreateMonitorRequestsDto>> nullBatchElementViolations =
                        validator.validate(new BatchCreateMonitorRequestsDto(
                                Arrays.asList((CreateMonitorRequestDto) null)));
                assertThat(nullBatchElementViolations)
                        .anyMatch(v -> v.getPropertyPath().toString().contains("endpoints[0]")
                                && "Endpoint item must not be null".equals(v.getMessage()));
            }

            RequestConfigInput secretDefaults = new RequestConfigInput(
                    1,
                    List.of(new RequestConfigInput.HeaderInput("Authorization", "Bearer top-secret-default", true)),
                    null,
                    new RequestConfigInput.AuthInput(
                            RequestConfig.AuthType.BASIC, null, "secret-user", "secret-pass", null, null, null),
                    null
            );
            RequestConfigInput secretEndpoint = new RequestConfigInput(
                    1,
                    List.of(new RequestConfigInput.HeaderInput("X-Api-Key", "endpoint-secret-key", true)),
                    new RequestConfigInput.BodyInput("application/json", "{\"secret\":\"body-val\"}", true),
                    new RequestConfigInput.AuthInput(
                            RequestConfig.AuthType.BEARER, "endpoint-bearer-token", null, null, null, null, null),
                    null
            );

            CreateMonitorRequest createWithSecrets = new CreateMonitorRequest(
                    "Payments",
                    "https://pay.example.com",
                    true,
                    120,
                    4000,
                    secretDefaults,
                    true,
                    List.of(new CreateMonitorRequestDto(
                            "Charge", "/charge", "POST", null, null, 200, null, 3, 2, secretEndpoint, true, true))
            );
            UpdateMonitorRequest updateWithSecrets = new UpdateMonitorRequest(
                    "Payments",
                    "https://pay.example.com",
                    true,
                    120,
                    4000,
                    secretDefaults,
                    true,
                    false,
                    false,
                    List.of(new UpsertMonitorEndpointDto(
                            UUID.randomUUID(), "Charge", "/charge", "POST",
                            null, null, 200, null, 3, 2, secretEndpoint, true, true))
            );

            assertThat(createWithSecrets.toString()).doesNotContain(
                    "top-secret-default", "secret-user", "secret-pass",
                    "endpoint-secret-key", "body-val", "endpoint-bearer-token");
            assertThat(updateWithSecrets.toString()).doesNotContain(
                    "top-secret-default", "secret-user", "secret-pass",
                    "endpoint-secret-key", "body-val", "endpoint-bearer-token");
        }
    }
}
