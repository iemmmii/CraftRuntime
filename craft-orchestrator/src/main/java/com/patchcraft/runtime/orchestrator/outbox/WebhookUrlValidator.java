package com.patchcraft.runtime.orchestrator.outbox;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;

/**
 * Guards Webhook Outbox submission and dispatch against SSRF and DNS rebinding attacks:
 * - Allows only http/https schemes without embedded userinfo credentials.
 * - Resolves hostname via DNS and blocks loopback, link-local (AWS/GCP/Azure IMDS 169.254.169.254),
 *   site-local RFC1918 private CIDRs, unspecified (0.0.0.0 / ::), and IPv6 ULA (fc00::/7) unless
 *   `craft.outbox.allow-private-urls=true` is explicitly enabled for local development/E2E tests.
 */
@Component
public class WebhookUrlValidator {

    private final boolean allowPrivateUrls;

    public WebhookUrlValidator() {
        this(false);
    }

    @Autowired
    public WebhookUrlValidator(@Value("${craft.outbox.allow-private-urls:false}") boolean allowPrivateUrls) {
        this.allowPrivateUrls = allowPrivateUrls;
    }

    public void validateOrThrow(String rawUrl) {
        if (rawUrl == null || rawUrl.isBlank()) {
            return;
        }
        URI uri;
        try {
            uri = URI.create(rawUrl.trim());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid callbackUrl syntax: " + e.getMessage(), e);
        }

        String scheme = uri.getScheme();
        if (scheme == null || (!"http".equalsIgnoreCase(scheme) && !"https".equalsIgnoreCase(scheme))) {
            throw new IllegalArgumentException("callbackUrl must use http or https scheme");
        }
        if (uri.getRawUserInfo() != null && !uri.getRawUserInfo().isBlank()) {
            throw new IllegalArgumentException("callbackUrl must not embed userinfo credentials");
        }
        String host = uri.getHost();
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("callbackUrl must contain a valid host");
        }

        if (allowPrivateUrls) {
            return;
        }

        String normalizedHost = host.toLowerCase();
        if ("localhost".equals(normalizedHost) || normalizedHost.endsWith(".localhost") || normalizedHost.endsWith(".internal")) {
            throw new IllegalArgumentException("SSRF blocked: private/internal callback host '" + host + "' is not allowed");
        }

        InetAddress[] addresses;
        try {
            addresses = resolveHost(host);
        } catch (UnknownHostException e) {
            throw new IllegalArgumentException("SSRF blocked: unable to resolve callback host '" + host + "'", e);
        }
        if (addresses.length == 0) {
            throw new IllegalArgumentException("SSRF blocked: callback host '" + host + "' resolved to no addresses");
        }
        for (InetAddress addr : addresses) {
            if (isDisallowedAddress(addr)) {
                throw new IllegalArgumentException(
                        "SSRF blocked: callback host '" + host + "' resolves to disallowed non-public IP " + addr.getHostAddress()
                );
            }
        }
    }

    protected InetAddress[] resolveHost(String host) throws UnknownHostException {
        return InetAddress.getAllByName(host);
    }

    public static boolean isDisallowedAddress(InetAddress addr) {
        if (addr.isAnyLocalAddress()
                || addr.isLoopbackAddress()
                || addr.isLinkLocalAddress()
                || addr.isSiteLocalAddress()
                || addr.isMulticastAddress()) {
            return true;
        }
        byte[] bytes = addr.getAddress();
        if (bytes.length == 4) {
            int b0 = bytes[0] & 0xFF;
            int b1 = bytes[1] & 0xFF;
            // 100.64.0.0/10 Carrier-Grade NAT (RFC 6598)
            if (b0 == 100 && b1 >= 64 && b1 <= 127) {
                return true;
            }
            // 0.0.0.0/8 current network
            if (b0 == 0) {
                return true;
            }
        } else if (bytes.length == 16) {
            int first = bytes[0] & 0xFF;
            // IPv6 Unique Local Address fc00::/7 (fc00..fdff)
            if ((first & 0xFE) == 0xFC) {
                return true;
            }
        }
        return false;
    }
}
