package broker.net;

import broker.handler.Login;
import broker.handler.ResponseMemory;
import broker.protocol.ApiKey;
import broker.protocol.ByteWriter;
import broker.protocol.ProtocolException;
import broker.util.Background;
import broker.util.ErrorLog;
import broker.util.PeerLog;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLException;

/** Accepts connections and serves each one on its own virtual thread. */
public final class BrokerServer implements AutoCloseable {
    private static final Logger LOG = System.getLogger(BrokerServer.class.getName());
    private static final long ACCEPT_RETRY_MILLIS = 100;
    /**
     * Connections that may wait to be accepted. Java's default of 50 is too small when many clients start at once.
     * Windows never allows more than 200.
     */
    private static final int WAITING_CONNECTIONS = 1000;
    private static final int MAX_BYTES_BEFORE_LOGIN = 64 * 1024;
    /** Longer than {@link #MAX_PAUSE_MILLIS}, so that a client that stopped sending does not make others fail. */
    private static final int MAX_MEMORY_WAIT_MILLIS = 60_000;
    /** How long a client may stop sending in the middle of a large request. */
    private static final int MAX_PAUSE_MILLIS = 30_000;
    /** On top of the pause, for a large request. Slower clients would keep its memory from others for too long. */
    private static final int MIN_BYTES_PER_MILLI = 100;
    private static final long CHECK_MILLIS = 200;
    private static final int CLOSE_MILLIS = 5000;

    private final ServerSocket listener;
    private final ConnectionLimits limits;
    private final Security security;
    private final RequestMemory requestMemory = new RequestMemory(Runtime.getRuntime().maxMemory() / 4);
    private final ResponseMemory responseMemory = new ResponseMemory(Runtime.getRuntime().maxMemory() / 4);
    private final Traffic traffic = new Traffic();
    private final TrafficLimit trafficLimit;
    private final Set<Connection> connections = ConcurrentHashMap.newKeySet();
    /** The connections that did not log in or agree on encryption yet. */
    private final Set<Connection> strangers = ConcurrentHashMap.newKeySet();
    /** How many connections each address has. */
    private final Map<InetAddress, Integer> perAddress = new ConcurrentHashMap<>();

    private BrokerServer(ServerSocket listener, ConnectionLimits limits, Security security) {
        this.listener = listener;
        this.limits = limits;
        this.security = security;
        this.trafficLimit = new TrafficLimit(limits.maxBytesPerSecond());
    }

    /** Reserves the address. Clients wait until {@link #start}. Port 0 picks a free port, see {@link #port()}. */
    public static BrokerServer bind(String host, int port, ConnectionLimits limits, Security security)
            throws IOException {
        InetSocketAddress address = new InetSocketAddress(host, port);
        if (address.isUnresolved()) {
            throw new IOException("Cannot resolve listen host " + host);
        }
        ServerSocket listener = new ServerSocket();
        try {
            listener.bind(address, WAITING_CONNECTIONS);
        } catch (IOException e) {
            listener.close();
            throw new IOException("Cannot listen on " + host + ":" + port + ": " + e.getMessage(), e);
        }
        return new BrokerServer(listener, limits, security);
    }

    /** Starts answering requests. */
    public void start(RequestRouter router) {
        // Created only once: without memory for it, the thread would end, and nobody could connect any more.
        Runnable accept = () -> accept(router);
        // A platform thread, because virtual threads alone would not keep the process running.
        Thread.ofPlatform().name("acceptor").start(() -> {
            while (!listener.isClosed()) {
                Background.survive("acceptor", accept);
            }
        });
        Background.repeat("connection-limits", CHECK_MILLIS, listener::isClosed, this::closeOverdue);
    }

    public int port() {
        return listener.getLocalPort();
    }

    public int connectionCount() {
        return connections.size();
    }

    public Traffic traffic() {
        return traffic;
    }

    /** Stops accepting and closes every open connection. */
    @Override
    public void close() throws IOException {
        listener.close();
        connections.forEach(Connection::close);
    }

    private void closeOverdue() {
        long now = System.nanoTime();
        connections.forEach(connection -> connection.closeIfOverdue(now));
    }

    private void accept(RequestRouter router) {
        try {
            Connection connection = new Connection(listener.accept());
            String refusal = findRefusal(connection);
            if (refusal != null) {
                PeerLog.warn(LOG, "Refusing {0}: {1}", connection.peer(), refusal);
                connection.close();
                return;
            }
            connections.add(connection);
            perAddress.merge(connection.address(), 1, Integer::sum);
            if (security.tls() != null || security.users() != null) {
                strangers.add(connection);
            }
            if (listener.isClosed()) { // close() may have missed this one
                connection.close();
            }
            try {
                Thread.ofVirtual().name("connection-" + connection.peer()).start(() -> serve(connection, router));
            } catch (Throwable e) { // not enough memory
                connection.close();
                forget(connection);
                throw e;
            }
        } catch (IOException e) {
            if (!listener.isClosed()) {
                ErrorLog.error(LOG, "Cannot accept a connection", e);
                pause(ACCEPT_RETRY_MILLIS);
            }
        }
    }

    private void forget(Connection connection) {
        connections.remove(connection);
        strangers.remove(connection);
        perAddress.computeIfPresent(connection.address(), (address, count) -> count == 1 ? null : count - 1);
    }

    /** Returns why there is no place for this connection, or null if there is. */
    private String findRefusal(Connection connection) {
        if (connections.size() >= limits.maxConnections()) {
            return "there are already " + limits.maxConnections() + " connections";
        }
        if (perAddress.getOrDefault(connection.address(), 0) >= limits.maxPerAddress()) {
            return "it already has " + limits.maxPerAddress() + " connections";
        }
        // Everybody can open connections, but this way strangers never take the last place from the users.
        return strangers.size() < Math.max(1, limits.maxConnections() / 2) ? null
                : "half of all connections are waiting for a login or encryption";
    }

    /** Serves one client until it goes away or breaks a rule. */
    private void serve(Connection connection, RequestRouter router) {
        Socket accepted = connection.socket();
        String peer = connection.peer();
        Tls tls = security.tls();
        Login login = security.users() == null ? Login.notNeeded()
                : Login.required(security.users(), security.permissions(), tls != null, peer);
        if (tls != null || !login.isComplete()) {
            connection.closeAfter(limits.loginMillis(), "it did not log in or agree on encryption in time");
        }
        try (accepted; Socket socket = tls == null ? accepted : tls.encrypt(accepted)) {
            try {
                answerRequests(connection, socket, login, router);
            } finally {
                // The end of an encrypted connection is a message too, which the client may not accept.
                connection.closeAfter(CLOSE_MILLIS, "it does not accept the end of the connection");
            }
        } catch (ProtocolException e) {
            PeerLog.warn(LOG, "Closing connection from {0}: {1}", peer, e.getMessage());
        } catch (SSLException e) {
            PeerLog.warn(LOG, "No encrypted connection with {0}: {1}", peer, e.getMessage());
        } catch (IOException e) {
            LOG.log(Level.DEBUG, "Connection from {0} ended: {1}", peer, e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException | OutOfMemoryError e) {
            ErrorLog.error(LOG, "Closing connection from " + peer + " after an internal error", e);
        } finally {
            forget(connection);
        }
    }

    /** Handles one request at a time, which keeps the responses in request order. */
    private void answerRequests(Connection connection, Socket socket, Login login, RequestRouter router)
            throws IOException, InterruptedException {
        Socket accepted = connection.socket();
        accepted.setTcpNoDelay(true);
        accepted.setSoTimeout(limits.idleMillis()); // only limits reading, not the time a request takes
        FrameReader frames = new FrameReader(new BufferedInputStream(socket.getInputStream()));
        // Not a DataOutputStream, because that one is synchronized, see ByteWriter.
        OutputStream out = new BufferedOutputStream(
                connection.limitWaiting(socket.getOutputStream(), limits.idleMillis()));
        while (!login.hasFailed()) {
            // Strangers cannot make the broker reserve much memory.
            int length = frames.readLength(login.isComplete() ? limits.maxRequestBytes()
                    : Math.min(limits.maxRequestBytes(), MAX_BYTES_BEFORE_LOGIN));
            if (length == -1) {
                return;
            }
            boolean hasMessages = frames.readApiKey(length) == ApiKey.PRODUCE.id();
            if (!hasMessages && length > requestMemory.maxBytesWithoutMessages()) {
                throw new ProtocolException("A request without messages has " + length + " bytes, but the limit is "
                        + requestMemory.maxBytesWithoutMessages());
            }
            if (login.isComplete()) { // encryption works too, or the length would not have arrived
                connection.removeLimit();
                strangers.remove(connection);
            }
            long delay;
            try (ResponseMemory.Share memory = responseMemory.newShare()) {
                ByteWriter response;
                ApiKey api;
                long start;
                try (RequestMemory.Reservation reserved = requestMemory.reserve(length, hasMessages,
                        MAX_MEMORY_WAIT_MILLIS)) {
                    if (reserved == null) {
                        PeerLog.warn(LOG, "Closing connection from {0}: no memory for a request of {1} bytes",
                                connection.peer(), String.valueOf(length));
                        return;
                    }
                    byte[] request = readRequest(connection, frames, length);
                    start = System.nanoTime();
                    response = router.route(request, login, memory, reserved);
                    api = RequestRouter.apiOf(request);
                }
                if (login.isComplete()) {
                    connection.removeLimit(); // maybe this request completed the login
                    strangers.remove(connection);
                }
                if (response != null) {
                    out.write(ByteBuffer.allocate(Integer.BYTES).putInt(response.size()).array());
                    response.writeTo(out);
                    out.flush();
                }
                int answered = response == null ? 0 : response.size();
                traffic.count(api, System.nanoTime() - start, length, answered);
                delay = delay(connection, login, api, length + (long) answered);
            }
            if (delay > 0) { // the answer was sent, but the client has to wait with the next request
                TimeUnit.NANOSECONDS.sleep(delay);
            }
        }
    }

    /** Other requests are small. Heartbeats, for example, must not be late because of a lot of messages. */
    private long delay(Connection connection, Login login, ApiKey api, long bytes) {
        if (api != ApiKey.PRODUCE && api != ApiKey.FETCH) {
            return 0;
        }
        Object client = login.user() == null ? connection.address() : login.user();
        return trafficLimit.delay(client, bytes, System.nanoTime());
    }

    private byte[] readRequest(Connection connection, FrameReader frames, int length) throws IOException {
        if (!RequestMemory.isLarge(length)) {
            return frames.readBody(length);
        }
        // Others may be waiting for the memory. Strangers never get here, so their limit is not replaced.
        connection.socket().setSoTimeout(Math.min(limits.idleMillis(), MAX_PAUSE_MILLIS));
        connection.closeAfter(MAX_PAUSE_MILLIS + length / MIN_BYTES_PER_MILLI, "it sends a large request too slowly");
        byte[] request = frames.readBody(length);
        connection.removeLimit();
        connection.socket().setSoTimeout(limits.idleMillis());
        return request;
    }

    private static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
