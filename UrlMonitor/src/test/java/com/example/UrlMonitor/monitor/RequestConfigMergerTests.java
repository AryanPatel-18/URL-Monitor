package com.example.UrlMonitor.monitor;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RequestConfigMergerTests {

    private static RequestConfig.EncryptedEnvelope env(String tag) {
        return new RequestConfig.EncryptedEnvelope(1, "iv-" + tag, "cipher-" + tag);
    }

    @Test
    void respectsInheritsMonitorDefaultsFlagAndNullConfigs() {
        RequestConfig.AuthConfig defaultAuth = new RequestConfig.AuthConfig(
                RequestConfig.AuthType.BEARER, env("default-token"), null, null, null, null, null);
        RequestConfig monitorDefaults = new RequestConfig(
                1,
                List.of(new RequestConfig.HeaderEntry("X-Default", "from-monitor", false, null)),
                new RequestConfig.BodyConfig("application/json", "{\"ignored\":true}", false, null),
                defaultAuth,
                new RequestConfig.AssertionsConfig(List.of(200), List.of("ignored"), Map.of(), List.of())
        );
        RequestConfig child = new RequestConfig(
                1,
                List.of(new RequestConfig.HeaderEntry("X-Child", "from-child", false, null)),
                new RequestConfig.BodyConfig("application/json", "{\"child\":true}", false, null),
                null,
                new RequestConfig.AssertionsConfig(List.of(201), List.of("ok"), Map.of(), List.of())
        );

        assertThat(RequestConfigMerger.merge(monitorDefaults, child, false)).isSameAs(child);
        assertThat(RequestConfigMerger.merge(null, child, true)).isSameAs(child);
        assertThat(RequestConfigMerger.merge(null, null, true)).isNull();

        RequestConfig inheritedOnly = RequestConfigMerger.merge(monitorDefaults, null, true);
        assertThat(inheritedOnly).isNotNull();
        assertThat(inheritedOnly.schemaVersion()).isEqualTo(RequestConfig.CURRENT_SCHEMA_VERSION);
        assertThat(inheritedOnly.headers()).containsExactlyElementsOf(monitorDefaults.headers());
        assertThat(inheritedOnly.auth()).isSameAs(defaultAuth);
        assertThat(inheritedOnly.body()).isNull();
        assertThat(inheritedOnly.assertions()).isNull();
    }

    @Test
    void mergesHeadersCaseInsensitivelyWithChildPrecedenceAndEnforcesMaxHeaders() {
        RequestConfig.EncryptedEnvelope defaultAuthHeader = env("default-auth-hdr");
        RequestConfig.EncryptedEnvelope childAuthHeader = env("child-auth-hdr");

        RequestConfig monitorDefaults = new RequestConfig(
                1,
                List.of(
                        new RequestConfig.HeaderEntry("Authorization", null, true, defaultAuthHeader),
                        new RequestConfig.HeaderEntry("X-Trace", "monitor-trace", false, null),
                        new RequestConfig.HeaderEntry("X-Monitor-Only", "shared", false, null)
                ),
                null,
                null,
                null
        );
        RequestConfig child = new RequestConfig(
                1,
                List.of(
                        new RequestConfig.HeaderEntry("authorization", null, true, childAuthHeader),
                        new RequestConfig.HeaderEntry(" x-trace ", "child-trace", false, null),
                        new RequestConfig.HeaderEntry("X-Child-Only", "specific", false, null)
                ),
                null,
                null,
                null
        );

        RequestConfig merged = RequestConfigMerger.merge(monitorDefaults, child, true);
        assertThat(merged.headers()).extracting(RequestConfig.HeaderEntry::name)
                .containsExactly("X-Monitor-Only", "authorization", " x-trace ", "X-Child-Only");
        assertThat(merged.headers().get(1).encryptedValue()).isSameAs(childAuthHeader);
        assertThat(merged.headers().get(2).value()).isEqualTo("child-trace");
        assertThat(RequestConfigMerger.merge(monitorDefaults, child)).isEqualTo(merged);

        List<RequestConfig.HeaderEntry> defaultHeaders = new ArrayList<>();
        for (int i = 0; i < 30; i++) {
            defaultHeaders.add(new RequestConfig.HeaderEntry("X-Default-" + i, "v" + i, false, null));
        }
        List<RequestConfig.HeaderEntry> childHeaders = new ArrayList<>();
        for (int i = 0; i < 21; i++) {
            childHeaders.add(new RequestConfig.HeaderEntry("X-Child-" + i, "c" + i, false, null));
        }

        RequestConfig largeDefaults = new RequestConfig(1, defaultHeaders, null, null, null);
        RequestConfig largeChild = new RequestConfig(1, childHeaders, null, null, null);

        assertThatThrownBy(() -> RequestConfigMerger.merge(largeDefaults, largeChild, true))
                .isInstanceOf(MonitorValidationException.class)
                .hasMessageContaining("50");
    }

    @Test
    void inheritsAuthWhenNullRespectsExplicitNoneOptOutAndKeepsBodyAndAssertionsChildOnly() {
        RequestConfig.EncryptedEnvelope defaultToken = env("bearer-default");
        RequestConfig.AuthConfig defaultAuth = new RequestConfig.AuthConfig(
                RequestConfig.AuthType.BEARER, defaultToken, null, null, null, null, null);
        RequestConfig.BodyConfig defaultBody = new RequestConfig.BodyConfig(
                "text/plain", "default-body", false, null);
        RequestConfig.AssertionsConfig defaultAssertions = new RequestConfig.AssertionsConfig(
                List.of(200), List.of("default"), Map.of("X-Def", "1"), List.of());
        RequestConfig monitorDefaults = new RequestConfig(
                1, List.of(), defaultBody, defaultAuth, defaultAssertions);

        RequestConfig.BodyConfig childBody = new RequestConfig.BodyConfig(
                "application/json", "{\"ping\":true}", false, null);
        RequestConfig.AssertionsConfig childAssertions = new RequestConfig.AssertionsConfig(
                List.of(204), List.of(), Map.of(), List.of());

        RequestConfig childInheritingAuth = new RequestConfig(1, List.of(), childBody, null, childAssertions);
        RequestConfig mergedInherited = RequestConfigMerger.merge(monitorDefaults, childInheritingAuth, true);
        assertThat(mergedInherited.auth()).isSameAs(defaultAuth);
        assertThat(mergedInherited.auth().token()).isSameAs(defaultToken);
        assertThat(mergedInherited.body()).isSameAs(childBody);
        assertThat(mergedInherited.assertions()).isSameAs(childAssertions);

        RequestConfig childOptOutAuth = new RequestConfig(
                1, List.of(), null, RequestConfig.AuthConfig.none(), null);
        RequestConfig mergedOptOut = RequestConfigMerger.merge(monitorDefaults, childOptOutAuth, true);
        assertThat(mergedOptOut.auth()).isNotNull();
        assertThat(mergedOptOut.auth().type()).isEqualTo(RequestConfig.AuthType.NONE);
        assertThat(mergedOptOut.body()).isNull();
        assertThat(mergedOptOut.assertions()).isNull();
    }
}
