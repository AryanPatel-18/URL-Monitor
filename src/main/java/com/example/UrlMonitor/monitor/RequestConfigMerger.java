package com.example.UrlMonitor.monitor;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Stateless merger for parent {@link Monitor#getDefaultRequestConfig()} and child
 * {@link MonitorRequest#getRequestConfig()} at the encrypted {@link RequestConfig} layer
 * (Decisions M-2, M-3, MON-03). Preserves {@link RequestConfig.EncryptedEnvelope} values untouched.
 */
public final class RequestConfigMerger {

    public static final int MAX_HEADERS = 50;

    private RequestConfigMerger() {
    }

    /**
     * Merges {@code monitorDefaults} into {@code childConfig} only when {@code inheritsMonitorDefaults}
     * is {@code true}; otherwise returns {@code childConfig} unchanged.
     */
    public static RequestConfig merge(
            RequestConfig monitorDefaults,
            RequestConfig childConfig,
            boolean inheritsMonitorDefaults) {
        if (!inheritsMonitorDefaults) {
            return childConfig;
        }
        return merge(monitorDefaults, childConfig);
    }

    /**
     * Merges {@code monitorDefaults} ({@code headers} and {@code auth} only) into {@code childConfig}.
     * Child headers override default headers case-insensitively; child {@code auth == null} inherits
     * default {@code auth} while explicit {@link RequestConfig.AuthType#NONE} disables it;
     * {@code body} and {@code assertions} remain strictly child-owned.
     */
    public static RequestConfig merge(RequestConfig monitorDefaults, RequestConfig childConfig) {
        if (monitorDefaults == null) {
            return childConfig;
        }
        if (childConfig == null) {
            if (monitorDefaults.headers().size() > MAX_HEADERS) {
                throw new MonitorValidationException(
                        "Too many headers after merging monitor defaults; maximum allowed is " + MAX_HEADERS);
            }
            return new RequestConfig(
                    RequestConfig.CURRENT_SCHEMA_VERSION,
                    monitorDefaults.headers(),
                    null,
                    monitorDefaults.auth(),
                    null
            );
        }

        Set<String> childHeaderNames = new HashSet<>();
        for (RequestConfig.HeaderEntry header : childConfig.headers()) {
            if (header != null && header.name() != null) {
                childHeaderNames.add(normalizeHeaderName(header.name()));
            }
        }

        List<RequestConfig.HeaderEntry> mergedHeaders = new ArrayList<>();
        for (RequestConfig.HeaderEntry defaultHeader : monitorDefaults.headers()) {
            if (defaultHeader != null && defaultHeader.name() != null
                    && !childHeaderNames.contains(normalizeHeaderName(defaultHeader.name()))) {
                mergedHeaders.add(defaultHeader);
            }
        }
        mergedHeaders.addAll(childConfig.headers());

        if (mergedHeaders.size() > MAX_HEADERS) {
            throw new MonitorValidationException(
                    "Too many headers after merging monitor defaults; maximum allowed is " + MAX_HEADERS);
        }

        RequestConfig.AuthConfig mergedAuth = childConfig.auth() != null
                ? childConfig.auth()
                : monitorDefaults.auth();

        return new RequestConfig(
                childConfig.schemaVersion(),
                mergedHeaders,
                childConfig.body(),
                mergedAuth,
                childConfig.assertions()
        );
    }

    private static String normalizeHeaderName(String name) {
        return name.trim().toLowerCase(Locale.ROOT);
    }
}
