package broker.app;

import broker.util.ErrorLog;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Supplier;

/** Serves one page of text over HTTP at /metrics. */
final class MetricsServer implements AutoCloseable {
    private static final Logger LOG = System.getLogger(MetricsServer.class.getName());
    private static final String PATH = "/metrics";

    static {
        // Java's web server has no limits by default, so slow clients could keep connections forever. It reads these
        // settings only once, before its first use.
        setIfMissing("sun.net.httpserver.maxReqTime", "10"); // seconds
        setIfMissing("sun.net.httpserver.maxRspTime", "30");
        setIfMissing("jdk.httpserver.maxConnections", "100");
    }

    private final HttpServer server;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    private MetricsServer(HttpServer server) {
        this.server = server;
    }

    private static void setIfMissing(String name, String value) {
        if (System.getProperty(name) == null) {
            System.setProperty(name, value);
        }
    }

    static MetricsServer start(String host, int port, Supplier<String> page) throws IOException {
        InetSocketAddress address = new InetSocketAddress(host, port);
        if (address.isUnresolved()) {
            throw new IOException("Cannot resolve metrics host " + host);
        }
        MetricsServer metrics;
        try {
            metrics = new MetricsServer(HttpServer.create(address, 0));
        } catch (IOException e) {
            throw new IOException("Cannot serve metrics on " + host + ":" + port + ": " + e.getMessage(), e);
        }
        metrics.server.setExecutor(metrics.executor);
        metrics.server.createContext(PATH, exchange -> answer(exchange, page));
        metrics.server.start();
        LOG.log(Level.INFO, "Metrics are at http://{0}:{1}" + PATH, host, String.valueOf(metrics.port()));
        return metrics;
    }

    int port() {
        return server.getAddress().getPort();
    }

    private static void answer(HttpExchange exchange, Supplier<String> page) throws IOException {
        try (exchange) {
            if (!exchange.getRequestURI().getPath().equals(PATH)) { // the context also gets longer paths
                exchange.sendResponseHeaders(404, -1);
                return;
            }
            if (!exchange.getRequestMethod().equals("GET")) {
                exchange.sendResponseHeaders(405, -1);
                return;
            }
            byte[] body = page.get().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
        } catch (RuntimeException e) {
            ErrorLog.error(LOG, "Cannot create the metrics page", e);
            throw e;
        }
    }

    @Override
    public void close() {
        server.stop(0);
        executor.shutdownNow();
    }
}
