package broker.app;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import broker.log.LogSettings;
import broker.log.Retention;
import broker.net.ConnectionLimits;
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
        assertEquals(new BrokerConfig("127.0.0.1", 9092, "127.0.0.1", 0, Path.of("data"), LogSettings.flushAlways(134_217_728),
                        Retention.FOREVER, 60_000, 604_800_000, new ConnectionLimits(104_857_600, 10_000, 600_000), null, null, null, "127.0.0.1", -1, Retention.UNLIMITED, 268_435_456),
                BrokerConfig.load());
    }

    @Test
    void argumentsOverrideTheFile(@TempDir Path dir) throws IOException {
        Path file = Files.writeString(dir.resolve("broker.properties"),
                "listen.host=0.0.0.0\nlisten.port=1000\nadvertised.host=example.org\nadvertised.port=3000\n");
        assertEquals(new BrokerConfig("0.0.0.0", 2000, "example.org", 3000, Path.of("elsewhere"), LogSettings.flushAlways(134_217_728),
                        Retention.FOREVER, 60_000, 604_800_000, new ConnectionLimits(104_857_600, 10_000, 600_000), null, null, null, "127.0.0.1", -1, Retention.UNLIMITED, 268_435_456),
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
    void messagesAreKeptForeverUnlessALimitIsSet() throws IOException {
        assertEquals(Retention.FOREVER, BrokerConfig.load().retention());
        assertEquals(new Retention(604_800_000, Retention.UNLIMITED),
                BrokerConfig.load("--retention.ms=604800000").retention());
        assertEquals(new Retention(Retention.UNLIMITED, 50_000_000_000L),
                BrokerConfig.load("--retention.bytes=50000000000").retention());
    }

    @Test
    void keyStoreIsReadButItsPasswordIsNotPrinted() throws IOException {
        BrokerConfig config = BrokerConfig.load("--tls.keystore=keys.p12", "--tls.keystore.password=hidden");
        assertEquals(new BrokerConfig.KeyStoreFile(Path.of("keys.p12"), "hidden"), config.tlsKeyStore());
        assertFalse(config.toString().contains("hidden"));
    }

    @Test
    void listeningOnAllAddressesNeedsAnAdvertisedHost() {
        assertThrows(IllegalArgumentException.class, () -> BrokerConfig.load("--listen.host=0.0.0.0"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"listen.port=1", "--listen.port", "--listen.prot=1", "--listen.port=x",
            "--listen.port=65536", "--listen.port=-1", "--request.max.bytes=0",
            "--segment.max.bytes=0", "--flush=never", "--flush.interval.ms=0", "--retention.ms=0", "--retention.bytes=-1", "--retention.check.interval.ms=0", "--connections.max=0", "--connections.max.idle.ms=0",
            "--transactional.id.expiration.ms=0", "--metrics.port=-1", "--offsets.retention.ms=0", "--tls.keystore=x", "--tls.keystore.password=x", "--permissions.file=x", "--disk.min.free.bytes=-1", "--client.max.bytes.per.second=0"})
    void badArgumentsAreRejected(String argument) {
        assertThrows(IllegalArgumentException.class, () -> BrokerConfig.load(argument));
    }
}
