package broker.net;

/**
 * @param maxRequestBytes larger requests close the connection
 * @param maxConnections further clients are turned away
 * @param idleMillis a connection is closed when its client sends nothing, or does not read its answers, for this long
 * @param loginMillis how long a client may take to log in and to agree on encryption
 * @param maxPerAddress how many connections may come from the same address
 * @param maxBytesPerSecond how fast each user, or each address without logins, may send and read messages
 */
public record ConnectionLimits(int maxRequestBytes, int maxConnections, int idleMillis, int loginMillis,
        int maxPerAddress, long maxBytesPerSecond) {
    public static final int DEFAULT_LOGIN_MILLIS = 15_000;
    public static final long NO_LIMIT = TrafficLimit.NONE;

    public ConnectionLimits(int maxRequestBytes, int maxConnections, int idleMillis) {
        this(maxRequestBytes, maxConnections, idleMillis, DEFAULT_LOGIN_MILLIS, Integer.MAX_VALUE, NO_LIMIT);
    }
}
