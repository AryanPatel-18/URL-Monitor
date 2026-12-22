package com.example.UrlMonitor.worker;

import com.example.UrlMonitor.common.LoadtestTargetAllowlist;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;

/**
 * Enforces outbound SSRF protections on every HTTP check execution (Section 10, Decision W-9).
 *
 * <p>Validates scheme ({@code http}/{@code https}), authority, port restrictions, hostnames,
 * and every resolved IPv4/IPv6 address (blocking loopback, private, CGNAT, link-local/cloud metadata,
 * documentation/benchmark, multicast, reserved, IPv4-mapped IPv6, and NAT64 addresses).
 */
@Component
public class SsrfValidator {

    /**
     * Injectable DNS lookup abstraction for unit testing without live DNS queries.
     */
    @FunctionalInterface
    public interface DnsResolver {
        InetAddress[] resolve(String host) throws UnknownHostException;
    }

    /**
     * Validated target metadata produced prior to outbound connection execution.
     */
    public record ValidatedTarget(
            URI uri,
            String host,
            int port,
            List<InetAddress> resolvedAddresses
    ) {
    }

    private static final Set<String> BLOCKED_SUFFIXES = Set.of(
            ".localhost",
            ".local",
            ".internal",
            ".arpa",
            ".localdomain"
    );

    private final Set<Integer> allowedPorts;
    private final DnsResolver dnsResolver;
    private final LoadtestTargetAllowlist loadtestTargetAllowlist;

    public SsrfValidator(WorkerProperties properties) {
        this(Objects.requireNonNull(properties, "properties must not be null").getAllowedPorts(),
                InetAddress::getAllByName,
                LoadtestTargetAllowlist.denyAll());
    }

    @Autowired
    public SsrfValidator(
            WorkerProperties properties,
            ObjectProvider<LoadtestTargetAllowlist> allowlistProvider) {
        this(Objects.requireNonNull(properties, "properties must not be null").getAllowedPorts(),
                InetAddress::getAllByName,
                allowlistProvider != null
                        ? allowlistProvider.getIfAvailable(LoadtestTargetAllowlist::denyAll)
                        : LoadtestTargetAllowlist.denyAll());
    }

    public SsrfValidator(Set<Integer> allowedPorts, DnsResolver dnsResolver) {
        this(allowedPorts, dnsResolver, LoadtestTargetAllowlist.denyAll());
    }

    public SsrfValidator(
            Set<Integer> allowedPorts,
            DnsResolver dnsResolver,
            LoadtestTargetAllowlist loadtestTargetAllowlist) {
        if (allowedPorts == null || allowedPorts.isEmpty()) {
            throw new IllegalArgumentException("allowedPorts must not be empty");
        }
        this.allowedPorts = Set.copyOf(allowedPorts);
        this.dnsResolver = Objects.requireNonNull(dnsResolver, "dnsResolver must not be null");
        this.loadtestTargetAllowlist = loadtestTargetAllowlist != null
                ? loadtestTargetAllowlist
                : LoadtestTargetAllowlist.denyAll();
    }

    /**
     * Joins a monitor {@code baseUrl} and request {@code path} cleanly without introducing {@code //},
     * preserving query parameters on either component.
     */
    public URI assembleTargetUri(String baseUrl, String path) {
        if (baseUrl == null || baseUrl.isBlank()) {
            throw new SsrfBlockedException("Target baseUrl must not be blank");
        }
        URI baseUri;
        try {
            baseUri = URI.create(baseUrl.trim());
        } catch (IllegalArgumentException ex) {
            throw new SsrfBlockedException("Invalid target baseUrl syntax");
        }
        if (baseUri.getScheme() == null || baseUri.getRawAuthority() == null) {
            throw new SsrfBlockedException("Target baseUrl must include scheme and host");
        }

        String normalizedReqPath = (path == null || path.isBlank()) ? "/" : path.trim();
        if (normalizedReqPath.contains("://")
                || normalizedReqPath.startsWith("//")
                || normalizedReqPath.contains("\\")) {
            throw new SsrfBlockedException("Invalid request path");
        }
        for (int i = 0; i < normalizedReqPath.length(); i++) {
            char c = normalizedReqPath.charAt(i);
            if (Character.isWhitespace(c) || Character.isISOControl(c)) {
                throw new SsrfBlockedException("Request path contains disallowed whitespace or control characters");
            }
        }

        // Separate fragment, query, and path components from request path
        String reqWithoutFragment = normalizedReqPath;
        String reqFragment = null;
        int hashIdx = reqWithoutFragment.indexOf('#');
        if (hashIdx >= 0) {
            reqFragment = reqWithoutFragment.substring(hashIdx + 1);
            reqWithoutFragment = reqWithoutFragment.substring(0, hashIdx);
        }

        String reqPathPart = reqWithoutFragment;
        String reqQueryPart = null;
        int queryIdx = reqWithoutFragment.indexOf('?');
        if (queryIdx >= 0) {
            reqPathPart = reqWithoutFragment.substring(0, queryIdx);
            reqQueryPart = reqWithoutFragment.substring(queryIdx + 1);
        }

        if (reqPathPart.isEmpty()) {
            reqPathPart = "/";
        } else if (!reqPathPart.startsWith("/")) {
            reqPathPart = "/" + reqPathPart;
        }
        if (reqPathPart.contains("//")) {
            throw new SsrfBlockedException("Request path must not contain '//'");
        }

        String baseRawPath = baseUri.getRawPath();
        if (baseRawPath == null) {
            baseRawPath = "";
        }
        while (baseRawPath.endsWith("/")) {
            baseRawPath = baseRawPath.substring(0, baseRawPath.length() - 1);
        }

        String joinedPath;
        if (baseRawPath.isEmpty()) {
            joinedPath = reqPathPart;
        } else {
            joinedPath = baseRawPath + reqPathPart;
        }

        String joinedQuery = combineQueries(baseUri.getRawQuery(), reqQueryPart);
        String fragment = reqFragment != null ? reqFragment : baseUri.getRawFragment();

        StringBuilder sb = new StringBuilder();
        sb.append(baseUri.getScheme()).append("://").append(baseUri.getRawAuthority()).append(joinedPath);
        if (joinedQuery != null && !joinedQuery.isEmpty()) {
            sb.append('?').append(joinedQuery);
        }
        if (fragment != null) {
            sb.append('#').append(fragment);
        }

        try {
            return URI.create(sb.toString());
        } catch (IllegalArgumentException ex) {
            throw new SsrfBlockedException("Assembled target URI is invalid");
        }
    }

    /**
     * Validates target URI policy and resolves all DNS addresses, blocking any unsafe IP address.
     */
    public ValidatedTarget validateAndResolve(URI uri) {
        if (uri == null) {
            throw new SsrfBlockedException("Target URI must not be null");
        }
        String scheme = uri.getScheme();
        if (scheme == null || (!"http".equalsIgnoreCase(scheme) && !"https".equalsIgnoreCase(scheme))) {
            throw new SsrfBlockedException("Unsupported URI scheme: " + scheme);
        }
        if (uri.getRawUserInfo() != null || (uri.getRawAuthority() != null && uri.getRawAuthority().contains("@"))) {
            throw new SsrfBlockedException("URI userInfo is not permitted");
        }
        if (uri.getRawFragment() != null) {
            throw new SsrfBlockedException("URI fragment is not permitted");
        }

        String rawHost = uri.getHost();
        if (rawHost == null || rawHost.isBlank()) {
            throw new SsrfBlockedException("Target host must not be blank");
        }
        if (rawHost.indexOf('%') >= 0) {
            throw new SsrfBlockedException("IPv6 zone identifiers are not permitted");
        }

        String cleanHost = stripIpv6BracketsAndTrailingDot(rawHost).toLowerCase(Locale.ROOT);
        int effectivePort = uri.getPort() != -1
                ? uri.getPort()
                : ("https".equalsIgnoreCase(scheme) ? 443 : 80);

        boolean allowlistCandidate = !cleanHost.isEmpty()
                && loadtestTargetAllowlist.isAllowed(cleanHost, effectivePort, null);

        if (cleanHost.isEmpty() || (!allowlistCandidate && isBlockedHostname(cleanHost))) {
            throw new SsrfBlockedException("Target host is blocked by SSRF policy: " + cleanHost);
        }

        if (!allowlistCandidate && !allowedPorts.contains(effectivePort)) {
            throw new SsrfBlockedException("Target port " + effectivePort + " is not in allowedPorts");
        }

        InetAddress[] resolved;
        try {
            resolved = dnsResolver.resolve(cleanHost);
        } catch (UnknownHostException ex) {
            throw new DnsResolutionException("DNS resolution failed for host: " + cleanHost, ex);
        }

        if (resolved == null || resolved.length == 0) {
            throw new SsrfBlockedException("DNS resolution returned no addresses for host: " + cleanHost);
        }

        for (InetAddress address : resolved) {
            if (address == null
                    || (isBlockedAddress(address)
                    && !loadtestTargetAllowlist.isAllowed(cleanHost, effectivePort, address))) {
                throw new SsrfBlockedException("Resolved IP address is blocked by SSRF policy");
            }
        }

        return new ValidatedTarget(uri, cleanHost, effectivePort, List.of(resolved));
    }

    static boolean isBlockedAddress(InetAddress address) {
        if (address.isAnyLocalAddress()
                || address.isLoopbackAddress()
                || address.isLinkLocalAddress()
                || address.isSiteLocalAddress()
                || address.isMulticastAddress()) {
            return true;
        }

        byte[] bytes = address.getAddress();
        if (bytes.length == 4) {
            return isBlockedIpv4(bytes);
        }
        if (bytes.length == 16) {
            return isBlockedIpv6(bytes, address);
        }
        return true;
    }

    private static boolean isBlockedIpv4(byte[] bytes) {
        int b0 = bytes[0] & 0xFF;
        int b1 = bytes[1] & 0xFF;
        int b2 = bytes[2] & 0xFF;

        // 0.0.0.0/8 ("this network" / unspecified)
        if (b0 == 0) {
            return true;
        }
        // 10.0.0.0/8 (private)
        if (b0 == 10) {
            return true;
        }
        // 100.64.0.0/10 (CGNAT / shared address space)
        if (b0 == 100 && b1 >= 64 && b1 <= 127) {
            return true;
        }
        // 127.0.0.0/8 (loopback)
        if (b0 == 127) {
            return true;
        }
        // 169.254.0.0/16 (link-local & cloud metadata 169.254.169.254)
        if (b0 == 169 && b1 == 254) {
            return true;
        }
        // 172.16.0.0/12 (private)
        if (b0 == 172 && b1 >= 16 && b1 <= 31) {
            return true;
        }
        // 192.0.0.0/24 (IETF protocol assignments)
        if (b0 == 192 && b1 == 0 && b2 == 0) {
            return true;
        }
        // 192.0.2.0/24 (TEST-NET-1 documentation)
        if (b0 == 192 && b1 == 0 && b2 == 2) {
            return true;
        }
        // 192.88.99.0/24 (deprecated 6to4 relay anycast)
        if (b0 == 192 && b1 == 88 && b2 == 99) {
            return true;
        }
        // 192.168.0.0/16 (private)
        if (b0 == 192 && b1 == 168) {
            return true;
        }
        // 198.18.0.0/15 (benchmarking)
        if (b0 == 198 && (b1 == 18 || b1 == 19)) {
            return true;
        }
        // 198.51.100.0/24 (TEST-NET-2 documentation)
        if (b0 == 198 && b1 == 51 && b2 == 100) {
            return true;
        }
        // 203.0.113.0/24 (TEST-NET-3 documentation)
        if (b0 == 203 && b1 == 0 && b2 == 113) {
            return true;
        }
        // 224.0.0.0/4 (multicast) and 240.0.0.0/4 (reserved / broadcast)
        return b0 >= 224;
    }

    private static boolean isBlockedIpv6(byte[] bytes, InetAddress address) {
        if (address instanceof Inet6Address inet6 && inet6.getScopeId() != 0) {
            return true;
        }

        // All-zero prefix check for ::, ::1, ::/96 (IPv4-compatible), ::ffff:0:0/96 (IPv4-mapped)
        boolean first10Zero = true;
        for (int i = 0; i < 10; i++) {
            if (bytes[i] != 0) {
                first10Zero = false;
                break;
            }
        }
        if (first10Zero) {
            // ::ffff:0:0/96 (IPv4-mapped IPv6)
            if ((bytes[10] & 0xFF) == 0xFF && (bytes[11] & 0xFF) == 0xFF) {
                return isBlockedIpv4(new byte[]{bytes[12], bytes[13], bytes[14], bytes[15]});
            }
            // ::/96 (::, ::1, deprecated IPv4-compatible)
            if (bytes[10] == 0 && bytes[11] == 0) {
                return true;
            }
        }

        int b0 = bytes[0] & 0xFF;
        int b1 = bytes[1] & 0xFF;
        int b2 = bytes[2] & 0xFF;
        int b3 = bytes[3] & 0xFF;

        // fc00::/7 (Unique Local Address)
        if ((b0 & 0xFE) == 0xFC) {
            return true;
        }
        // fe80::/10 (Link-local)
        if (b0 == 0xFE && (b1 & 0xC0) == 0x80) {
            return true;
        }
        // ff00::/8 (Multicast)
        if (b0 == 0xFF) {
            return true;
        }
        // 64:ff9b::/96 (NAT64 well-known prefix) and 64:ff9b:1::/48 (NAT64 local-use)
        if (b0 == 0x00 && b1 == 0x64 && b2 == 0xFF && b3 == 0x9B) {
            return true;
        }
        // 100::/64 (Discard-only)
        if (b0 == 0x01 && b1 == 0x00 && b2 == 0x00 && b3 == 0x00
                && bytes[4] == 0 && bytes[5] == 0 && bytes[6] == 0 && bytes[7] == 0) {
            return true;
        }
        // 2001:db8::/32 (Documentation)
        if (b0 == 0x20 && b1 == 0x01 && b2 == 0x0D && b3 == 0xB8) {
            return true;
        }
        // 2001::/32 (Teredo tunneling)
        if (b0 == 0x20 && b1 == 0x01 && b2 == 0x00 && b3 == 0x00) {
            return true;
        }
        // 2002::/16 (6to4 embeds IPv4 in bytes 2..5)
        if (b0 == 0x20 && b1 == 0x02) {
            return isBlockedIpv4(new byte[]{bytes[2], bytes[3], bytes[4], bytes[5]});
        }

        return false;
    }

    private static boolean isBlockedHostname(String host) {
        if ("localhost".equals(host)) {
            return true;
        }
        for (String suffix : BLOCKED_SUFFIXES) {
            if (host.endsWith(suffix)) {
                return true;
            }
        }
        return false;
    }

    private static String stripIpv6BracketsAndTrailingDot(String rawHost) {
        String h = rawHost.trim();
        if (h.startsWith("[") && h.endsWith("]") && h.length() > 2) {
            h = h.substring(1, h.length() - 1);
        }
        while (h.endsWith(".")) {
            h = h.substring(0, h.length() - 1);
        }
        return h;
    }

    private static String combineQueries(String baseQuery, String reqQuery) {
        boolean hasBase = baseQuery != null && !baseQuery.isEmpty();
        boolean hasReq = reqQuery != null && !reqQuery.isEmpty();
        if (hasBase && hasReq) {
            return baseQuery + "&" + reqQuery;
        }
        if (hasReq) {
            return reqQuery;
        }
        return hasBase ? baseQuery : null;
    }
}
