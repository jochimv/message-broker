package broker.app;

import broker.log.LogSettings;
import broker.log.Retention;
import broker.net.ConnectionLimits;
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
 * @param retentionCheckMillis how often old messages are deleted
 * @param transactionalIdExpirationMillis how long to remember a transactional ID that is not used
 * @param tlsKeyStore the key for encrypted connections, or null to accept only connections without encryption
 * @param usersFile who may connect, or null for everybody
 * @param permissionsFile what each user may do, or null for everything
 * @param metricsPort {@link #NO_METRICS} if they are off
 * @param offsetsRetentionMillis how long to keep committed offsets of groups that are not used
 * @param minFreeDiskBytes refuse new messages when the disk has less space, or 0 to try until it is full
 */
public record BrokerConfig(String listenHost, int listenPort, String advertisedHost, int advertisedPort,
        Path dataDir, LogSettings logSettings, Retention retention, int retentionCheckMillis,
        int transactionalIdExpirationMillis, ConnectionLimits connectionLimits, KeyStoreFile tlsKeyStore,
        Path usersFile, Path permissionsFile, String metricsHost, int metricsPort, long offsetsRetentionMillis,
        long minFreeDiskBytes) {
    static final int NO_METRICS = -1;

    public record KeyStoreFile(Path file, String password) {

        @Override
        public String toString() {
            return file.toString(); // without the password
        }
    }

    private static final String LISTEN_HOST = "listen.host";
    private static final String LISTEN_PORT = "listen.port";
    private static final String MAX_REQUEST_BYTES = "request.max.bytes";
    private static final String MAX_CONNECTIONS = "connections.max";
    private static final String MAX_PER_ADDRESS = "connections.max.per.address";
    private static final String MAX_CLIENT_BYTES = "client.max.bytes.per.second";
    private static final String MAX_IDLE = "connections.max.idle.ms";
    private static final String MAX_LOGIN = "connections.max.login.ms";
    private static final String ADVERTISED_HOST = "advertised.host";
    private static final String ADVERTISED_PORT = "advertised.port";
    private static final String DATA_DIR = "data.dir";
    private static final String MIN_FREE_DISK = "disk.min.free.bytes";
    private static final String FLUSH = "flush";
    private static final String FLUSH_INTERVAL = "flush.interval.ms";
    private static final String MAX_SEGMENT_BYTES = "segment.max.bytes";
    private static final String RETENTION_AGE = "retention.ms";
    private static final String RETENTION_BYTES = "retention.bytes";
    private static final String RETENTION_CHECK = "retention.check.interval.ms";
    private static final String TRANSACTIONAL_ID_EXPIRATION = "transactional.id.expiration.ms";
    private static final String TLS_KEY_STORE = "tls.keystore";
    private static final String TLS_PASSWORD = "tls.keystore.password";
    private static final String USERS_FILE = "users.file";
    private static final String PERMISSIONS_FILE = "permissions.file";
    private static final String OFFSETS_RETENTION = "offsets.retention.ms";
    private static final String METRICS_HOST = "metrics.host";
    private static final String METRICS_PORT = "metrics.port";
    private static final Set<String> NAMES = Set.of(LISTEN_HOST, LISTEN_PORT, ADVERTISED_HOST, ADVERTISED_PORT,
            DATA_DIR, MIN_FREE_DISK, MAX_SEGMENT_BYTES, FLUSH, FLUSH_INTERVAL, RETENTION_AGE,
            RETENTION_BYTES, RETENTION_CHECK,
            MAX_LOGIN, MAX_REQUEST_BYTES, MAX_CONNECTIONS, MAX_PER_ADDRESS, MAX_CLIENT_BYTES, MAX_IDLE,
            TRANSACTIONAL_ID_EXPIRATION, TLS_KEY_STORE, TLS_PASSWORD, USERS_FILE, PERMISSIONS_FILE, METRICS_HOST, METRICS_PORT, OFFSETS_RETENTION);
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
        if (settings.containsKey(PERMISSIONS_FILE) && !settings.containsKey(USERS_FILE)) {
            throw new IllegalArgumentException(PERMISSIONS_FILE + " needs " + USERS_FILE
                    + ", because otherwise nobody knows who a client is");
        }
        return new BrokerConfig(
                listenHost,
                intSetting(settings, LISTEN_PORT, 9092, 0, 65_535),
                advertisedHost,
                intSetting(settings, ADVERTISED_PORT, 0, 0, 65_535),
                Path.of(settings.getProperty(DATA_DIR, "data")),
                new LogSettings(
                        intSetting(settings, MAX_SEGMENT_BYTES, 128 * 1024 * 1024, 1, Integer.MAX_VALUE),
                        flushInterval(settings)),
                new Retention(limitSetting(settings, RETENTION_AGE), limitSetting(settings, RETENTION_BYTES)),
                intSetting(settings, RETENTION_CHECK, 60_000, 1, Integer.MAX_VALUE),
                intSetting(settings, TRANSACTIONAL_ID_EXPIRATION, 7 * 24 * 60 * 60 * 1000, 1, Integer.MAX_VALUE),
                new ConnectionLimits(
                        intSetting(settings, MAX_REQUEST_BYTES, 100 * 1024 * 1024, 1, Integer.MAX_VALUE),
                        intSetting(settings, MAX_CONNECTIONS, 10_000, 1, Integer.MAX_VALUE),
                        intSetting(settings, MAX_IDLE, 10 * 60 * 1000, 1, Integer.MAX_VALUE),
                        intSetting(settings, MAX_LOGIN, ConnectionLimits.DEFAULT_LOGIN_MILLIS, 1, Integer.MAX_VALUE),
                        intSetting(settings, MAX_PER_ADDRESS, Integer.MAX_VALUE, 1, Integer.MAX_VALUE),
                        longSetting(settings, MAX_CLIENT_BYTES, ConnectionLimits.NO_LIMIT, 1, Long.MAX_VALUE)),
                keyStoreSetting(settings),
                settings.containsKey(USERS_FILE) ? Path.of(settings.getProperty(USERS_FILE)) : null,
                settings.containsKey(PERMISSIONS_FILE) ? Path.of(settings.getProperty(PERMISSIONS_FILE)) : null,
                settings.getProperty(METRICS_HOST, "127.0.0.1"),
                settings.containsKey(METRICS_PORT) ? intSetting(settings, METRICS_PORT, 0, 0, 65_535) : NO_METRICS,
                limitSetting(settings, OFFSETS_RETENTION),
                longSetting(settings, MIN_FREE_DISK, 256 * 1024 * 1024, 0, Long.MAX_VALUE));
    }

    private static KeyStoreFile keyStoreSetting(Properties settings) {
        String file = settings.getProperty(TLS_KEY_STORE);
        String password = settings.getProperty(TLS_PASSWORD);
        if ((file == null) != (password == null)) {
            throw new IllegalArgumentException("Set both " + TLS_KEY_STORE + " and " + TLS_PASSWORD + ", or neither");
        }
        return file == null ? null : new KeyStoreFile(Path.of(file), password);
    }

    /** Returns 0 for flush=always, which is the default. */
    private static int flushInterval(Properties settings) {
        String mode = settings.getProperty(FLUSH, "always");
        int interval = intSetting(settings, FLUSH_INTERVAL, 1000, 1, Integer.MAX_VALUE);
        return switch (mode) {
            case "always" -> 0;
            case "interval" -> interval;
            default -> throw new IllegalArgumentException(FLUSH + " must be always or interval, not: " + mode);
        };
    }

    /** Unlimited unless it is set. */
    private static long limitSetting(Properties settings, String name) {
        return longSetting(settings, name, Retention.UNLIMITED, 1, Long.MAX_VALUE);
    }

    private static int intSetting(Properties settings, String name, int defaultValue, int min, int max) {
        return (int) longSetting(settings, name, defaultValue, min, max);
    }

    private static long longSetting(Properties settings, String name, long defaultValue, long min, long max) {
        String text = settings.getProperty(name);
        if (text == null) {
            return defaultValue;
        }
        try {
            long value = Long.parseLong(text.trim());
            if (value >= min && value <= max) {
                return value;
            }
        } catch (NumberFormatException e) {
            // reported below, together with values out of range
        }
        throw new IllegalArgumentException(name + " must be a number from " + min + " to " + max + ", not: " + text);
    }
}
