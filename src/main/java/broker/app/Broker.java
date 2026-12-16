package broker.app;

import broker.handler.BrokerIdentity;
import broker.net.BrokerServer;
import broker.net.RequestRouter;
import broker.topic.PartitionLogs;
import broker.topic.TopicRegistry;
import java.io.IOException;

/** A running broker: opens the data, then serves clients until closed. */
public final class Broker implements AutoCloseable {
    private static final int BROKER_ID = 0;

    private final DirectoryLock lock;
    private final PartitionLogs logs;
    private final BrokerServer server;

    private Broker(DirectoryLock lock, PartitionLogs logs, BrokerServer server) {
        this.lock = lock;
        this.logs = logs;
        this.server = server;
    }

    public static Broker start(BrokerConfig config) throws IOException {
        DirectoryLock lock = DirectoryLock.acquire(config.dataDir());
        PartitionLogs logs = null;
        try {
            TopicRegistry topics = TopicRegistry.open(config.dataDir());
            logs = PartitionLogs.open(config.dataDir(), topics, config.maxSegmentBytes());
            // Bound before the rest, because the advertised port may be the one chosen by the system.
            BrokerServer server =
                    BrokerServer.bind(config.listenHost(), config.listenPort(), config.maxRequestBytes());
            int advertisedPort = config.advertisedPort() == 0 ? server.port() : config.advertisedPort();
            BrokerIdentity identity = new BrokerIdentity(BROKER_ID, config.advertisedHost(), advertisedPort);
            server.start(new RequestRouter(identity, topics, logs));
            return new Broker(lock, logs, server);
        } catch (IOException | RuntimeException e) {
            if (logs != null) {
                logs.close();
            }
            lock.close();
            throw e;
        }
    }

    public int port() {
        return server.port();
    }

    /** Stops serving first and releases the directory last. */
    @Override
    public void close() throws IOException {
        try (lock; logs; server) {
            // closed in reverse order, even if closing one of them fails
        }
    }
}
