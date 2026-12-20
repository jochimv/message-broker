package broker.net;

/**
 * @param maxRequestBytes larger requests close the connection
 * @param maxConnections further clients are turned away
 * @param idleMillis a connection is closed when its client sends nothing for this long
 */
public record ConnectionLimits(int maxRequestBytes, int maxConnections, int idleMillis) {
}
