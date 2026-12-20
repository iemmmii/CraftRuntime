package com.patchcraft.runtime.orchestrator.outbox;

import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.UnknownHostException;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WebhookUrlValidatorTest {

    @Test
    void blocksSsrfLoopbackMetadataPrivateAndDnsRebindingTargets() {
        WebhookUrlValidator strict = new WebhookUrlValidator(false) {
            @Override
            protected InetAddress[] resolveHost(String host) throws UnknownHostException {
                return switch (host) {
                    case "hooks.public.example" -> new InetAddress[]{InetAddress.getByName("93.184.216.34")};
                    case "rebind.evil.example" -> new InetAddress[]{InetAddress.getByName("169.254.169.254")};
                    case "cgnat.evil.example" -> new InetAddress[]{InetAddress.getByName("100.64.10.5")};
                    default -> InetAddress.getAllByName(host);
                };
            }
        };

        assertThatCode(() -> strict.validateOrThrow("https://hooks.public.example/patchcraft"))
                .doesNotThrowAnyException();

        for (String blocked : new String[]{
                "file:///etc/passwd",
                "gopher://127.0.0.1:6379/_INFO",
                "https://user:pass@hooks.public.example/cb",
                "http://localhost:8080/internal/tasks",
                "http://127.0.0.1:8080/api/tasks",
                "http://169.254.169.254/latest/meta-data/",
                "http://10.0.0.5/internal",
                "http://192.168.1.10/admin",
                "http://rebind.evil.example/hook",
                "http://cgnat.evil.example/hook"
        }) {
            assertThatThrownBy(() -> strict.validateOrThrow(blocked))
                    .as("Expected SSRF rejection for %s", blocked)
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void allowsLocalhostWhenPrivateUrlsExplicitlyEnabledForDevAndE2E() {
        WebhookUrlValidator dev = new WebhookUrlValidator(true);
        assertThatCode(() -> dev.validateOrThrow("http://127.0.0.1:18080/callback"))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> dev.validateOrThrow("ftp://127.0.0.1/file"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void webhookDeliveryClientRefusesHttp302RedirectSsrfBypass() throws Exception {
        com.sun.net.httpserver.HttpServer server = com.sun.net.httpserver.HttpServer.create(
                new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        try {
            server.createContext("/redirect", exchange -> {
                exchange.getResponseHeaders().add("Location", "http://169.254.169.254/latest/meta-data/");
                exchange.sendResponseHeaders(302, -1);
                exchange.close();
            });
            server.start();
            String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/redirect";
            RestClientWebhookDeliveryClient client = new RestClientWebhookDeliveryClient(
                    java.time.Duration.ofSeconds(2), java.time.Duration.ofSeconds(3));
            assertThatThrownBy(() -> client.postJson(url, "{\"ok\":true}", "idem-redirect-test"))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("302");
        } finally {
            server.stop(0);
        }
    }
}
