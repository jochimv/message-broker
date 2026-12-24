package broker.app;

import broker.app.BrokerConfig.KeyStoreFile;
import broker.auth.Users;
import broker.handler.BrokerIdentity;
import broker.handler.Stores;
import broker.net.BrokerServer;
import broker.net.RequestRouter;
import broker.net.Security;
import broker.net.Tls;
import java.io.IOException;

/** A running broker: opens the data, then serves clients until closed. */
public final class Broker implements AutoCloseable {
    private static final int BROKER_ID = 0;

    private final DirectoryLock lock;
    private final Stores stores;
    private final BrokerServer server;

    private Broker(DirectoryLock lock, Stores stores, BrokerServer server) {
        this.lock = lock;
        this.stores = stores;
        this.server = server;
    }

    @SuppressWarnings("try") // some resources are only listed to be closed
    public static Broker start(BrokerConfig config) throws IOException {
        KeyStoreFile keys = config.tlsKeyStore();
        Tls tls = keys == null ? null : Tls.load(keys.file(), keys.password());
        Users users = config.usersFile() == null ? null : Users.load(config.usersFile());
        DirectoryLock lock = DirectoryLock.acquire(config.dataDir());
        Stores stores = null;
        try {
            stores = Stores.open(config.dataDir(), config.logSettings(), config.transactionalIdExpirationMillis());
            stores.logs().deleteOldMessagesRegularly(config.retention(), config.retentionCheckMillis());
            // Bound before the rest, because the advertised port may be the one chosen by the system.
            BrokerServer server = BrokerServer.bind(config.listenHost(), config.listenPort(),
                    config.connectionLimits(), new Security(tls, users));
            int advertisedPort = config.advertisedPort() == 0 ? server.port() : config.advertisedPort();
            BrokerIdentity identity = new BrokerIdentity(BROKER_ID, config.advertisedHost(), advertisedPort);
            server.start(new RequestRouter(identity, stores, config.retention()));
            return new Broker(lock, stores, server);
        } catch (IOException | RuntimeException e) {
            try (lock; Stores openStores = stores) {
                throw e; // after closing what is open; null is skipped
            }
        }
    }

    public int port() {
        return server.port();
    }

    /** Stops serving first and releases the directory last. */
    @Override
    public void close() throws IOException {
        try (lock; stores; server) {
            // closed in reverse order, even if closing one of them fails
        }
    }
}
