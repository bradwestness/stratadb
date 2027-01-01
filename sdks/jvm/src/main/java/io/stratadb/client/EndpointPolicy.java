package io.stratadb.client;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;

/**
 * Strict HTTP/HTTPS origin endpoint validator enforcing scheme allowlisting, no userinfo/path/query/fragment,
 * no HTTPS-to-HTTP TLS downgrade, and trusted seed-host allowlisting on server-supplied redirects and routes.
 */
final class EndpointPolicy {
    static final int MAX_HTTP_RESPONSE_BYTES = 16 * 1024 * 1024;

    record ParsedEndpoint(String normalized, String scheme, String host) {}

    static String readBoundedBody(HttpResponse<InputStream> resp, int attempts) throws IOException {
        long declared = resp.headers().firstValueAsLong("content-length").orElse(-1L);
        if (declared > MAX_HTTP_RESPONSE_BYTES) {
            InputStream body = resp.body();
            if (body != null) {
                body.close();
            }
            throw new StrataException(
                    "LimitExceeded",
                    "HTTP response exceeds " + MAX_HTTP_RESPONSE_BYTES + " bytes",
                    "RESPONSE_TOO_LARGE",
                    false,
                    attempts,
                    null);
        }
        try (InputStream in = resp.body()) {
            if (in == null) {
                return "";
            }
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            byte[] buf = new byte[16 * 1024];
            int total = 0;
            int n;
            while ((n = in.read(buf)) >= 0) {
                total += n;
                if (total > MAX_HTTP_RESPONSE_BYTES) {
                    throw new StrataException(
                            "LimitExceeded",
                            "HTTP response exceeds " + MAX_HTTP_RESPONSE_BYTES + " bytes",
                            "RESPONSE_TOO_LARGE",
                            false,
                            attempts,
                            null);
                }
                out.write(buf, 0, n);
            }
            return out.toString(StandardCharsets.UTF_8);
        }
    }

    private final Set<String> trustedHosts;
    private final boolean requireTls;

    EndpointPolicy(Collection<String> seeds) {
        Set<String> hosts = new HashSet<>();
        boolean tls = false;
        for (String seed : seeds) {
            ParsedEndpoint parsed = parseEndpoint(seed);
            if (parsed != null) {
                if ("https".equals(parsed.scheme())) {
                    tls = true;
                }
                hosts.add(parsed.host());
                if ("localhost".equals(parsed.host())
                        || "127.0.0.1".equals(parsed.host())
                        || "::1".equals(parsed.host())) {
                    hosts.add("localhost");
                    hosts.add("127.0.0.1");
                    hosts.add("::1");
                }
            }
        }
        this.trustedHosts = Set.copyOf(hosts);
        this.requireTls = tls;
    }

    String validateRouteEndpoint(String raw) {
        ParsedEndpoint parsed = parseEndpoint(raw);
        if (parsed == null) {
            return null;
        }
        if (requireTls && !"https".equals(parsed.scheme())) {
            return null;
        }
        return trustedHosts.contains(parsed.host()) ? parsed.normalized() : null;
    }

    static String normalizeSeedUrl(String raw) {
        ParsedEndpoint parsed = parseEndpoint(raw);
        if (parsed == null) {
            throw new StrataException(
                    "InvalidArgument",
                    "invalid StrataDB endpoint URL: " + raw,
                    "INVALID_ENDPOINT",
                    false,
                    1,
                    null);
        }
        return parsed.normalized();
    }

    static ParsedEndpoint parseEndpoint(String raw) {
        if (raw == null) {
            return null;
        }
        String trimmed = raw.trim();
        if (trimmed.isEmpty()) {
            return null;
        }
        for (int i = 0; i < trimmed.length(); i++) {
            char ch = trimmed.charAt(i);
            if (ch <= 0x20 || ch == 0x7f) {
                return null;
            }
        }
        URI uri;
        try {
            uri = URI.create(trimmed);
        } catch (IllegalArgumentException ex) {
            return null;
        }
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        if (!"http".equals(scheme) && !"https".equals(scheme)) {
            return null;
        }
        if (uri.getRawUserInfo() != null
                || uri.getRawQuery() != null
                || uri.getRawFragment() != null) {
            return null;
        }
        String path = uri.getRawPath();
        if (path != null && !path.isEmpty() && !"/".equals(path)) {
            return null;
        }
        String rawHost = uri.getHost();
        if (rawHost == null || rawHost.isEmpty()) {
            return null;
        }
        String host = rawHost.toLowerCase(Locale.ROOT);
        if (host.startsWith("[") && host.endsWith("]")) {
            host = host.substring(1, host.length() - 1);
        }
        String authority = uri.getPort() >= 0 ? rawHost + ":" + uri.getPort() : rawHost;
        return new ParsedEndpoint(scheme + "://" + authority, scheme, host);
    }
}
