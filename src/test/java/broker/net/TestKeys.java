package broker.net;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Path;

/** Creates keys with the tool of the JDK, because Java has no public API for certificates. */
final class TestKeys {
    static final String PASSWORD = "secret";

    private TestKeys() {
    }

    static Path create(Path directory) throws Exception {
        Path file = directory.resolve("broker.p12");
        Path keytool = Path.of(System.getProperty("java.home"), "bin", "keytool");
        Process process = new ProcessBuilder(keytool.toString(), "-genkeypair", "-alias", "broker", "-keyalg", "EC",
                "-dname", "CN=localhost", "-ext", "SAN=DNS:localhost,IP:127.0.0.1", "-validity", "2", "-storetype",
                "PKCS12", "-keystore", file.toString(), "-storepass", PASSWORD).inheritIO().start();
        assertEquals(0, process.waitFor());
        return file;
    }
}
