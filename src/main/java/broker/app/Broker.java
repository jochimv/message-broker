package broker.app;

import broker.group.OffsetStore;
import broker.handler.BrokerIdentity;
import broker.log.ProducerIds;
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
    private final OffsetStore offsets;
    private final BrokerServer server;

    private Broker(DirectoryLock lock, PartitionLogs logs, OffsetStore offsets, BrokerServer server) {
        this.lock = lock;
        this.logs = logs;
        this.offsets = offsets;
        this.server = server;
    }

    @SuppressWarnings("try") // some resources are only listed to be closed
    public static Broker start(BrokerConfig config) throws IOException {
        DirectoryLock lock = DirectoryLock.acquire(config.dataDir());
        PartitionLogs logs = null;
        OffsetStore offsets = null;
        try {
            TopicRegistry topics = TopicRegistry.open(config.dataDir());
            logs = PartitionLogs.open(config.dataDir(), topics, config.logSettings());
            logs.deleteOldMessagesRegularly(config.retention(), config.retentionCheckMillis());
            offsets = OffsetStore.open(config.dataDir());
            ProducerIds producerIds = ProducerIds.open(config.dataDir());
            // Bound before the rest, because the advertised port may be the one chosen by the system.
            BrokerServer server =
                    BrokerServer.bind(config.listenHost(), config.listenPort(), config.connectionLimits());
            int advertisedPort = config.advertisedPort() == 0 ? server.port() : config.advertisedPort();
            BrokerIdentity identity = new BrokerIdentity(BROKER_ID, config.advertisedHost(), advertisedPort);
            server.start(new RequestRouter(identity, topics, logs, offsets, producerIds, config.retention()));
            return new Broker(lock, logs, offsets, server);
        } catch (IOException | RuntimeException e) {
            try (lock; PartitionLogs openLogs = logs; OffsetStore openOffsets = offsets) {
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
        try (lock; logs; offsets; server) {
            // closed in reverse order, even if closing one of them fails
        }
    }
}
