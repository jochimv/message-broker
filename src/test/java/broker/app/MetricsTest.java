package broker.app;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class MetricsTest {
    @TempDir
    Path dir;

    @Test
    void servesOnePage() throws Exception {
        try (Broker broker = start("--metrics.port=0"); HttpClient client = HttpClient.newHttpClient()) {
            HttpResponse<String> page = send(client, broker, "GET", "/metrics");
            assertEquals(200, page.statusCode());
            assertTrue(page.body().contains("\nbroker_connections 0\n"), page.body());
            assertTrue(page.body().contains("\nbroker_requests_total{type=\"FETCH\"} 0\n"), page.body());
            assertEquals(404, send(client, broker, "GET", "/").statusCode());
            assertEquals(404, send(client, broker, "GET", "/metrics/more").statusCode());
            assertEquals(405, send(client, broker, "POST", "/metrics").statusCode());
        }
    }

    private static HttpResponse<String> send(HttpClient client, Broker broker, String method, String path)
            throws Exception {
        URI uri = URI.create("http://127.0.0.1:" + broker.metricsPort() + path);
        return client.send(HttpRequest.newBuilder(uri).method(method, BodyPublishers.noBody()).build(),
                BodyHandlers.ofString());
    }

    @Test
    void aTakenPortStopsTheStart() throws IOException {
        try (ServerSocket taken = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            assertThrows(IOException.class, () -> start("--metrics.port=" + taken.getLocalPort()));
        }
        start("--metrics.port=0").close(); // everything was released
    }

    @Test
    void namesCannotBreakThePage() {
        assertEquals("group=\"a\\\"} 1\\n\\\\b\"", MetricsPage.label("group", "a\"} 1\n\\b"));
    }

    private Broker start(String argument) throws IOException {
        return Broker.start(BrokerConfig.load("--listen.port=0", "--data.dir=" + dir, argument));
    }
}
