package broker.app;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import broker.log.LogSettings;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class BrokerConfigTest {

    @Test
    void defaults() throws IOException {
        assertEquals(new BrokerConfig("127.0.0.1", 9092, "127.0.0.1", 0, Path.of("data"), LogSettings.flushAlways(134_217_728), 104_857_600),
                BrokerConfig.load());
    }

    @Test
    void argumentsOverrideTheFile(@TempDir Path dir) throws IOException {
        Path file = Files.writeString(dir.resolve("broker.properties"),
                "listen.host=0.0.0.0\nlisten.port=1000\nadvertised.host=example.org\nadvertised.port=3000\n");
        assertEquals(new BrokerConfig("0.0.0.0", 2000, "example.org", 3000, Path.of("elsewhere"), LogSettings.flushAlways(134_217_728), 104_857_600),
                BrokerConfig.load("--listen.port=2000", "--config=" + file, "--data.dir=elsewhere"));
    }

    @Test
    void flushingInTheBackgroundIsOptional() throws IOException {
        assertEquals(0, BrokerConfig.load("--flush=always").logSettings().flushIntervalMillis());
        assertEquals(1000, BrokerConfig.load("--flush=interval").logSettings().flushIntervalMillis());
        assertEquals(50, BrokerConfig.load("--flush=interval", "--flush.interval.ms=50").logSettings()
                .flushIntervalMillis());
    }

    @Test
    void listeningOnAllAddressesNeedsAnAdvertisedHost() {
        assertThrows(IllegalArgumentException.class, () -> BrokerConfig.load("--listen.host=0.0.0.0"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"listen.port=1", "--listen.port", "--listen.prot=1", "--listen.port=x",
            "--listen.port=65536", "--listen.port=-1", "--request.max.bytes=0",
            "--segment.max.bytes=0", "--flush=never", "--flush.interval.ms=0"})
    void badArgumentsAreRejected(String argument) {
        assertThrows(IllegalArgumentException.class, () -> BrokerConfig.load(argument));
    }
}
