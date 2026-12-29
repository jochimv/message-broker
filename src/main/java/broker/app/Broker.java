package broker.app;

import broker.app.BrokerConfig.KeyStoreFile;
import broker.auth.Permissions;
import broker.auth.Users;
import broker.handler.BrokerIdentity;
import broker.handler.Stores;
import broker.net.BrokerServer;
import broker.net.RequestRouter;
import broker.net.Security;
import broker.net.Tls;
import broker.util.Background;
import java.io.IOException;

/** A running broker: opens the data, then serves clients until closed. */
public final class Broker implements AutoCloseable {
    private static final int BROKER_ID = 0;
    private static final long USERS_CHECK_MILLIS = 1000;
    private static final long KEYS_CHECK_MILLIS = 1000;

    private final DirectoryLock lock;
    private final Stores stores;
    private final BrokerServer server;
    private final MetricsServer metrics; // null if they are off
    private volatile boolean closed;

    private Broker(DirectoryLock lock, Stores stores, BrokerServer server, MetricsServer metrics) {
        this.lock = lock;
        this.stores = stores;
        this.server = server;
        this.metrics = metrics;
    }

    @SuppressWarnings("try") // some resources are only listed to be closed
    public static Broker start(BrokerConfig config) throws IOException {
        KeyStoreFile keys = config.tlsKeyStore();
        Tls tls = keys == null ? null : Tls.load(keys.file(), keys.password());
        Users users = config.usersFile() == null ? null : Users.load(config.usersFile());
        Permissions permissions = config.permissionsFile() == null ? null : Permissions.load(config.permissionsFile());
        DirectoryLock lock = DirectoryLock.acquire(config.dataDir());
        Stores stores = null;
        BrokerServer server = null;
        try {
            stores = Stores.open(config.dataDir(), config.logSettings(), config.transactionalIdExpirationMillis(),
                    config.minFreeDiskBytes());
            stores.logs().deleteOldMessagesRegularly(config.retention(), config.retentionCheckMillis());
            // Bound before the rest, because the advertised port may be the one chosen by the system.
            server = BrokerServer.bind(config.listenHost(), config.listenPort(),
                    config.connectionLimits(), new Security(tls, users, permissions));
            int advertisedPort = config.advertisedPort() == 0 ? server.port() : config.advertisedPort();
            BrokerIdentity identity = new BrokerIdentity(BROKER_ID, config.advertisedHost(), advertisedPort);
            RequestRouter router = new RequestRouter(identity, stores, config.retention(),
                    config.offsetsRetentionMillis());
            MetricsServer metrics = startMetrics(config, server, stores);
            server.start(router);
            Broker broker = new Broker(lock, stores, server, metrics);
            if (tls != null) {
                Background.repeat("tls", KEYS_CHECK_MILLIS, () -> broker.closed,
                        () -> tls.refresh(System.currentTimeMillis()));
            }
            if (users != null) {
                Background.repeat("users", USERS_CHECK_MILLIS, () -> broker.closed, users::refresh);
            }
            if (permissions != null) {
                Background.repeat("permissions", USERS_CHECK_MILLIS, () -> broker.closed, permissions::refresh);
            }
            return broker;
        } catch (IOException | RuntimeException e) {
            try (lock; Stores openStores = stores; BrokerServer openServer = server) {
                throw e; // after closing what is open; null is skipped
            }
        }
    }

    private static MetricsServer startMetrics(BrokerConfig config, BrokerServer server, Stores stores)
            throws IOException {
        return config.metricsPort() == BrokerConfig.NO_METRICS ? null
                : MetricsServer.start(config.metricsHost(), config.metricsPort(),
                        () -> MetricsPage.write(server, stores));
    }

    /** Only if metrics are on. */
    int metricsPort() {
        return metrics.port();
    }

    public int port() {
        return server.port();
    }

    /** Stops serving first and releases the directory last. */
    @Override
    public void close() throws IOException {
        closed = true;
        try (lock; stores; server; metrics) {
            // closed in reverse order, even if closing one of them fails
        }
    }
}
