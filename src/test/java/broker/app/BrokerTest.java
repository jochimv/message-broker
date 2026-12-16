package broker.app;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.InetAddress;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class BrokerTest {
    @TempDir
    Path dir;

    @Test
    void secondBrokerCannotUseTheSameDirectory() throws IOException {
        BrokerConfig config = config("--listen.port=0");
        try (Broker first = Broker.start(config)) {
            assertTrue(first.port() > 0);
            IOException e = assertThrows(IOException.class, () -> Broker.start(config));
            assertTrue(e.getMessage().contains("Another broker"), e.getMessage());
        }
        Broker.start(config).close(); // released again
    }

    @Test
    void failedStartReleasesTheDirectory() throws IOException {
        try (ServerSocket taken = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            assertThrows(IOException.class, () -> Broker.start(config("--listen.port=" + taken.getLocalPort())));
        }
        Broker.start(config("--listen.port=0")).close();
    }

    private BrokerConfig config(String port) throws IOException {
        return BrokerConfig.load(port, "--data.dir=" + dir);
    }
}
