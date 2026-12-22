package com.example.UrlMonitor.common;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.net.InetAddress;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Set;

/**
 * Isolated load-testing properties ({@code monitor.loadtest.*}) used strictly when the
 * {@code loadtest} Spring profile is active alongside explicit allowlist opt-in.
 */
@Validated
@ConfigurationProperties(prefix = "monitor.loadtest")
public class LoadtestProperties {

    private static final Set<String> RESTRICTED_SUFFIXES = Set.of(
            ".localhost",
            ".internal",
            ".local",
            ".arpa",
            ".localdomain"
    );

    /**
     * Normalized {@code host:port} tuple parsed from {@code monitor.loadtest.allowed-targets}.
     */
    public record HostPort(String host, int port) {
        public String asTuple() {
            return host + ":" + port;
        }
    }

    private boolean mockAllowlistEnabled = false;
    private Set<String> allowedTargets = Set.of();

    public boolean isMockAllowlistEnabled() {
        return mockAllowlistEnabled;
    }

    public void setMockAllowlistEnabled(boolean mockAllowlistEnabled) {
        this.mockAllowlistEnabled = mockAllowlistEnabled;
    }

    public Set<String> getAllowedTargets() {
        return allowedTargets;
    }

    public void setAllowedTargets(Set<String> allowedTargets) {
        if (allowedTargets == null || allowedTargets.isEmpty()) {
            this.allowedTargets = Set.of();
            return;
        }
        Set<String> normalized = new LinkedHashSet<>(allowedTargets.size());
        for (String target : allowedTargets) {
            HostPort parsed = parseHostPort(target);
            normalized.add(parsed.asTuple());
        }
        this.allowedTargets = Set.copyOf(normalized);
    }

    /**
     * Parses and validates an explicit {@code host:port} target entry, rejecting blanks,
     * wildcards, {@code localhost}, restricted DNS suffixes, IP literals, and invalid ports.
     */
    public static HostPort parseHostPort(String rawTarget) {
        if (rawTarget == null || rawTarget.isBlank()) {
            throw new IllegalArgumentException("allowedTargets entry must not be blank");
        }
        String trimmed = rawTarget.trim();
        if (trimmed.contains("*")) {
            throw new IllegalArgumentException("allowedTargets entry must not contain wildcards: " + rawTarget);
        }

        int colonIdx = trimmed.lastIndexOf(':');
        if (colonIdx <= 0 || colonIdx == trimmed.length() - 1) {
            throw new IllegalArgumentException("allowedTargets entry must be in host:port format: " + rawTarget);
        }

        String hostPart = trimmed.substring(0, colonIdx);
        String portPart = trimmed.substring(colonIdx + 1);

        String ipCandidate = hostPart;
        if (ipCandidate.startsWith("[") && ipCandidate.endsWith("]") && ipCandidate.length() > 2) {
            ipCandidate = ipCandidate.substring(1, ipCandidate.length() - 1);
        }
        if (isIpLiteral(ipCandidate)) {
            throw new IllegalArgumentException("allowedTargets entry must not be an IP literal: " + rawTarget);
        }

        for (int i = 0; i < hostPart.length(); i++) {
            char c = hostPart.charAt(i);
            if (Character.isWhitespace(c)
                    || Character.isISOControl(c)
                    || c == ':'
                    || c == '['
                    || c == ']'
                    || c == '%'
                    || c == '/'
                    || c == '\\'
                    || c == '@'
                    || c == '?'
                    || c == '#') {
                throw new IllegalArgumentException("allowedTargets host contains invalid characters: " + rawTarget);
            }
        }

        String cleanHost = stripTrailingDots(hostPart).toLowerCase(Locale.ROOT);
        if (cleanHost.isEmpty() || isRestrictedHostname(cleanHost) || isIpLiteral(cleanHost)) {
            throw new IllegalArgumentException("allowedTargets host is not permitted: " + rawTarget);
        }

        int port = parseValidPort(portPart, rawTarget);
        return new HostPort(cleanHost, port);
    }

    private static int parseValidPort(String portPart, String rawTarget) {
        if (portPart.isEmpty()) {
            throw new IllegalArgumentException("Invalid port in allowedTargets entry: " + rawTarget);
        }
        for (int i = 0; i < portPart.length(); i++) {
            if (!Character.isDigit(portPart.charAt(i))) {
                throw new IllegalArgumentException("Invalid port in allowedTargets entry: " + rawTarget);
            }
        }
        int port;
        try {
            port = Integer.parseInt(portPart);
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException("Invalid port in allowedTargets entry: " + rawTarget, ex);
        }
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("Port out of range (1..65535) in allowedTargets entry: " + rawTarget);
        }
        return port;
    }

    private static boolean isRestrictedHostname(String cleanHost) {
        if ("localhost".equals(cleanHost)) {
            return true;
        }
        for (String suffix : RESTRICTED_SUFFIXES) {
            if (cleanHost.endsWith(suffix)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isIpLiteral(String candidate) {
        if (candidate == null || candidate.isEmpty()) {
            return false;
        }
        try {
            InetAddress.ofLiteral(candidate);
            return true;
        } catch (IllegalArgumentException ex) {
            return false;
        }
    }

    private static String stripTrailingDots(String host) {
        String h = host;
        while (h.endsWith(".")) {
            h = h.substring(0, h.length() - 1);
        }
        return h;
    }
}
