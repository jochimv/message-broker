package broker.handler;

/** How this broker presents itself to clients. */
public record BrokerIdentity(int id, String host, int port) {
}
