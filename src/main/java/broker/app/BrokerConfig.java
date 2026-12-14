package broker.app;

import java.io.IOException;
import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import java.util.Set;

/**
 * Settings from an optional properties file, overridden by {@code --name=value} arguments.
 *
 * @param advertisedHost the host that clients are told to connect to
 * @param advertisedPort the port that clients are told to connect to, or 0 for the port it listens on
 */
public record BrokerConfig(String listenHost, int listenPort, String advertisedHost, int advertisedPort,
        Path dataDir, int maxSegmentBytes, int maxRequestBytes) {
    private static final String LISTEN_HOST = "listen.host";
    private static final String LISTEN_PORT = "listen.port";
    private static final String MAX_REQUEST_BYTES = "request.max.bytes";
    private static final String ADVERTISED_HOST = "advertised.host";
    private static final String ADVERTISED_PORT = "advertised.port";
    private static final String DATA_DIR = "data.dir";
    private static final String MAX_SEGMENT_BYTES = "segment.max.bytes";
    private static final Set<String> NAMES = Set.of(LISTEN_HOST, LISTEN_PORT, ADVERTISED_HOST, ADVERTISED_PORT,
            DATA_DIR, MAX_SEGMENT_BYTES, MAX_REQUEST_BYTES);
    private static final String CONFIG_ARGUMENT = "config";

    /** @throws IllegalArgumentException if a setting is unknown or has an invalid value */
    public static BrokerConfig load(String... args) throws IOException {
        Properties overrides = new Properties();
        for (String arg : args) {
            int equals = arg.indexOf('=');
            if (!arg.startsWith("--") || equals < 0) {
                throw new IllegalArgumentException("Expected --name=value but got: " + arg);
            }
            overrides.setProperty(arg.substring(2, equals), arg.substring(equals + 1));
        }

        Properties settings = new Properties();
        Object file = overrides.remove(CONFIG_ARGUMENT);
        if (file != null) {
            try (Reader reader = Files.newBufferedReader(Path.of((String) file))) {
                settings.load(reader);
            }
        }
        settings.putAll(overrides);

        for (String name : settings.stringPropertyNames()) {
            if (!NAMES.contains(name)) {
                throw new IllegalArgumentException("Unknown setting: " + name);
            }
        }
        String listenHost = settings.getProperty(LISTEN_HOST, "127.0.0.1");
        String advertisedHost = settings.getProperty(ADVERTISED_HOST, listenHost);
        if (advertisedHost.equals("0.0.0.0") || advertisedHost.equals("::")) {
            throw new IllegalArgumentException("Clients cannot connect to " + advertisedHost + ", so set "
                    + ADVERTISED_HOST + " to a name or address they can reach");
        }
        return new BrokerConfig(
                listenHost,
                intSetting(settings, LISTEN_PORT, 9092, 0, 65_535),
                advertisedHost,
                intSetting(settings, ADVERTISED_PORT, 0, 0, 65_535),
                Path.of(settings.getProperty(DATA_DIR, "data")),
                intSetting(settings, MAX_SEGMENT_BYTES, 128 * 1024 * 1024, 1, Integer.MAX_VALUE),
                intSetting(settings, MAX_REQUEST_BYTES, 100 * 1024 * 1024, 1, Integer.MAX_VALUE));
    }

    private static int intSetting(Properties settings, String name, int defaultValue, int min, int max) {
        String text = settings.getProperty(name);
        if (text == null) {
            return defaultValue;
        }
        try {
            int value = Integer.parseInt(text.trim());
            if (value >= min && value <= max) {
                return value;
            }
        } catch (NumberFormatException e) {
            // reported below, together with values out of range
        }
        throw new IllegalArgumentException(name + " must be a number from " + min + " to " + max + ", not: " + text);
    }
}
