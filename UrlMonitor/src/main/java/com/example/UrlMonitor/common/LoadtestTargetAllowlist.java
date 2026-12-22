package com.example.UrlMonitor.common;

import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.stereotype.Component;

import java.net.Inet6Address;
import java.net.InetAddress;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;

/**
 * Fail-closed allowlist guard for isolated Docker load testing ({@code @Profile("loadtest")}).
 *
 * <p>Always defaults to {@link #denyAll()} across default, {@code local}, {@code docker},
 * {@code test}, and {@code prod} profiles. Activates only when {@code loadtest} profile AND
 * {@code monitor.loadtest.mock-allowlist-enabled=true} are both present, and throws
 * {@link IllegalStateException} if {@code prod} or {@code production} is also active.
 */
public interface LoadtestTargetAllowlist {

    /**
     * Evaluates whether the given {@code host:port} (and optional resolved {@code address}) is
     * permitted by the active loadtest allowlist.
     *
     * <p>When {@code address} is {@code null}, evaluates only whether {@code host:port} is an
     * allowlisted tuple candidate. When {@code address} is non-null, additionally enforces that
     * the resolved IP is NOT loopback, unspecified, CGNAT, link-local/metadata, multicast, or
     * another restricted/special-use IPv4/IPv6 range.
     */
    boolean isAllowed(String host, int port, InetAddress address);

    static LoadtestTargetAllowlist denyAll() {
        return (host, port, address) -> false;
    }

    @Component
    @Profile("loadtest")
    @ConditionalOnProperty(
            prefix = "monitor.loadtest",
            name = "mock-allowlist-enabled",
            havingValue = "true"
    )
    class ProfileScopedLoadtestTargetAllowlist implements LoadtestTargetAllowlist {

        private final Set<String> allowedTuples;

        public ProfileScopedLoadtestTargetAllowlist(
                Environment environment,
                LoadtestProperties properties) {
            Objects.requireNonNull(environment, "environment must not be null");
            Objects.requireNonNull(properties, "properties must not be null");

            if (environment.acceptsProfiles(Profiles.of("prod | production"))) {
                throw new IllegalStateException(
                        "LoadtestTargetAllowlist cannot be activated when 'prod' or 'production' profile is active");
            }
            if (!environment.acceptsProfiles(Profiles.of("loadtest"))) {
                throw new IllegalStateException(
                        "LoadtestTargetAllowlist requires the 'loadtest' Spring profile to be active");
            }
            if (!properties.isMockAllowlistEnabled()) {
                throw new IllegalStateException(
                        "LoadtestTargetAllowlist requires monitor.loadtest.mock-allowlist-enabled=true");
            }
            if (properties.getAllowedTargets().isEmpty()) {
                throw new IllegalStateException(
                        "LoadtestTargetAllowlist requires non-empty monitor.loadtest.allowed-targets when enabled");
            }

            Set<String> tuples = new LinkedHashSet<>(properties.getAllowedTargets().size());
            for (String entry : properties.getAllowedTargets()) {
                tuples.add(LoadtestProperties.parseHostPort(entry).asTuple());
            }
            this.allowedTuples = Set.copyOf(tuples);
        }

        @Override
        public boolean isAllowed(String host, int port, InetAddress address) {
            if (host == null || host.isBlank() || port < 1 || port > 65535) {
                return false;
            }
            String cleanHost = normalizeHost(host);
            if (cleanHost.isEmpty() || !allowedTuples.contains(cleanHost + ":" + port)) {
                return false;
            }
            if (address == null) {
                return true;
            }
            return isPermittedTargetAddress(address);
        }

        private static boolean isPermittedTargetAddress(InetAddress address) {
            if (address.isAnyLocalAddress()
                    || address.isLoopbackAddress()
                    || address.isLinkLocalAddress()
                    || address.isMulticastAddress()) {
                return false;
            }

            byte[] bytes = address.getAddress();
            if (bytes.length == 4) {
                return isPermittedIpv4(bytes);
            }
            if (bytes.length == 16) {
                return isPermittedIpv6(bytes, address);
            }
            return false;
        }

        private static boolean isPermittedIpv4(byte[] bytes) {
            int b0 = bytes[0] & 0xFF;
            int b1 = bytes[1] & 0xFF;
            int b2 = bytes[2] & 0xFF;

            // Reject 0.0.0.0/8 ("this network")
            if (b0 == 0) {
                return false;
            }
            // Reject 100.64.0.0/10 (CGNAT / shared address space)
            if (b0 == 100 && b1 >= 64 && b1 <= 127) {
                return false;
            }
            // Reject 127.0.0.0/8 (loopback)
            if (b0 == 127) {
                return false;
            }
            // Reject 169.254.0.0/16 (link-local & cloud metadata 169.254.169.254)
            if (b0 == 169 && b1 == 254) {
                return false;
            }
            // Reject 192.0.0.0/24 (IETF protocol assignments) & 192.0.2.0/24 (TEST-NET-1)
            if (b0 == 192 && b1 == 0 && (b2 == 0 || b2 == 2)) {
                return false;
            }
            // Reject 192.88.99.0/24 (deprecated 6to4 relay)
            if (b0 == 192 && b1 == 88 && b2 == 99) {
                return false;
            }
            // Reject 198.18.0.0/15 (benchmarking)
            if (b0 == 198 && (b1 == 18 || b1 == 19)) {
                return false;
            }
            // Reject 198.51.100.0/24 (TEST-NET-2) & 203.0.113.0/24 (TEST-NET-3)
            if ((b0 == 198 && b1 == 51 && b2 == 100) || (b0 == 203 && b1 == 0 && b2 == 113)) {
                return false;
            }
            // Reject 224.0.0.0/4 (multicast) and 240.0.0.0/4 (reserved / broadcast)
            if (b0 >= 224) {
                return false;
            }

            // Explicitly permit remaining non-blocked IPv4 ranges (RFC1918 Docker bridge and public IPv4)
            return true;
        }

        private static boolean isPermittedIpv6(byte[] bytes, InetAddress address) {
            if (address instanceof Inet6Address inet6 && inet6.getScopeId() != 0) {
                return false;
            }

            boolean first10Zero = true;
            for (int i = 0; i < 10; i++) {
                if (bytes[i] != 0) {
                    first10Zero = false;
                    break;
                }
            }
            if (first10Zero) {
                // ::ffff:0:0/96 (IPv4-mapped IPv6) -> evaluate embedded IPv4 restrictions
                if ((bytes[10] & 0xFF) == 0xFF && (bytes[11] & 0xFF) == 0xFF) {
                    byte[] mappedV4 = new byte[]{bytes[12], bytes[13], bytes[14], bytes[15]};
                    return isPermittedIpv4(mappedV4);
                }
                // ::/96 (::, ::1, deprecated IPv4-compatible)
                if (bytes[10] == 0 && bytes[11] == 0) {
                    return false;
                }
            }

            int b0 = bytes[0] & 0xFF;
            int b1 = bytes[1] & 0xFF;
            int b2 = bytes[2] & 0xFF;
            int b3 = bytes[3] & 0xFF;

            // fe80::/10 (Link-local) and fec0::/10 (Deprecated site-local)
            if ((b0 & 0xFF) == 0xFE && (b1 & 0xC0) == 0x80) {
                return false;
            }
            if ((b0 & 0xFF) == 0xFE && (b1 & 0xC0) == 0xC0) {
                return false;
            }
            // ff00::/8 (Multicast)
            if (b0 == 0xFF) {
                return false;
            }
            // 64:ff9b::/96 / 64:ff9b:1::/48 (NAT64)
            if (b0 == 0x00 && b1 == 0x64 && b2 == 0xFF && b3 == 0x9B) {
                return false;
            }
            // 100::/64 (Discard-only)
            if (b0 == 0x01 && b1 == 0x00 && b2 == 0x00 && b3 == 0x00
                    && bytes[4] == 0 && bytes[5] == 0 && bytes[6] == 0 && bytes[7] == 0) {
                return false;
            }
            // 2001:db8::/32 (Documentation) & 2001::/32 (Teredo)
            if (b0 == 0x20 && b1 == 0x01 && ((b2 == 0x0D && b3 == 0xB8) || (b2 == 0x00 && b3 == 0x00))) {
                return false;
            }
            // 2002::/16 (6to4 embeds IPv4 in bytes 2..5)
            if (b0 == 0x20 && b1 == 0x02) {
                return isPermittedIpv4(new byte[]{bytes[2], bytes[3], bytes[4], bytes[5]});
            }

            // Explicitly permit remaining non-blocked IPv6 ranges (ULA fc00::/7 and public IPv6)
            return true;
        }

        private static String normalizeHost(String rawHost) {
            String h = rawHost.trim();
            while (h.endsWith(".")) {
                h = h.substring(0, h.length() - 1);
            }
            return h.toLowerCase(Locale.ROOT);
        }
    }

    @Configuration
    class FallbackConfiguration {

        @Bean
        @ConditionalOnMissingBean(LoadtestTargetAllowlist.class)
        LoadtestTargetAllowlist denyAllLoadtestTargetAllowlist() {
            return LoadtestTargetAllowlist.denyAll();
        }
    }
}
