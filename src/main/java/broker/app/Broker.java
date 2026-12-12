package broker.app;

import broker.handler.BrokerIdentity;
import broker.net.BrokerServer;
import broker.net.RequestRouter;
import broker.topic.TopicRegistry;
import java.io.IOException;

/** A running broker: opens the data, then serves clients until closed. */
public final class Broker implements AutoCloseable {
    private static final int BROKER_ID = 0;

    private final BrokerServer server;

    private Broker(BrokerServer server) {
        this.server = server;
    }

    public static Broker start(BrokerConfig config) throws IOException {
        TopicRegistry topics = TopicRegistry.open(config.dataDir());
        // Bound first, because the advertised port may be the one chosen by the system.
        BrokerServer server = BrokerServer.bind(config.listenHost(), config.listenPort(), config.maxRequestBytes());
        int advertisedPort = config.advertisedPort() == 0 ? server.port() : config.advertisedPort();
        BrokerIdentity identity = new BrokerIdentity(BROKER_ID, config.advertisedHost(), advertisedPort);
        server.start(new RequestRouter(identity, topics));
        return new Broker(server);
    }

    public int port() {
        return server.port();
    }

    @Override
    public void close() throws IOException {
        server.close();
    }
}
