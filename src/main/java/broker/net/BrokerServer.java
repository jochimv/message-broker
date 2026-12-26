package broker.net;

import broker.handler.Login;
import broker.handler.ResponseMemory;
import broker.protocol.ApiKey;
import broker.protocol.ByteWriter;
import broker.protocol.ProtocolException;
import broker.util.Background;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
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
    private final Set<Connection> connections = ConcurrentHashMap.newKeySet();

    private BrokerServer(ServerSocket listener, ConnectionLimits limits, Security security) {
        this.listener = listener;
        this.limits = limits;
        this.security = security;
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
        // A platform thread, because virtual threads alone would not keep the process running.
        Thread.ofPlatform().name("acceptor").start(() -> {
            while (!listener.isClosed()) {
                Background.survive("acceptor", () -> accept(router));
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
            if (connections.size() >= limits.maxConnections()) {
                LOG.log(Level.WARNING, "Refusing {0}: there are already {1} connections", connection.peer(),
                        String.valueOf(limits.maxConnections()));
                connection.close();
                return;
            }
            connections.add(connection);
            if (listener.isClosed()) { // close() may have missed this one
                connection.close();
            }
            Thread.ofVirtual().name("connection-" + connection.peer()).start(() -> serve(connection, router));
        } catch (IOException e) {
            if (!listener.isClosed()) {
                LOG.log(Level.ERROR, "Cannot accept a connection", e);
                pause(ACCEPT_RETRY_MILLIS);
            }
        }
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
            LOG.log(Level.WARNING, "Closing connection from {0}: {1}", peer, e.getMessage());
        } catch (SSLException e) {
            LOG.log(Level.WARNING, "No encrypted connection with {0}: {1}", peer, e.getMessage());
        } catch (IOException e) {
            LOG.log(Level.DEBUG, "Connection from {0} ended: {1}", peer, e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException | OutOfMemoryError e) {
            LOG.log(Level.ERROR, "Closing connection from " + peer + " after an internal error", e);
        } finally {
            connections.remove(connection);
        }
    }

    /** Handles one request at a time, which keeps the responses in request order. */
    private void answerRequests(Connection connection, Socket socket, Login login, RequestRouter router)
            throws IOException, InterruptedException {
        Socket accepted = connection.socket();
        accepted.setTcpNoDelay(true);
        accepted.setSoTimeout(limits.idleMillis()); // only limits reading, not the time a request takes
        FrameReader frames = new FrameReader(new BufferedInputStream(socket.getInputStream()));
        DataOutputStream out = new DataOutputStream(new BufferedOutputStream(
                connection.limitWaiting(socket.getOutputStream(), limits.idleMillis())));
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
            if (login.isComplete()) {
                connection.removeLimit(); // encryption works too, or the length would not have arrived
            }
            try (ResponseMemory.Share memory = responseMemory.newShare()) {
                ByteWriter response;
                ApiKey api;
                long start;
                try (RequestMemory.Reservation reserved = requestMemory.reserve(length, hasMessages,
                        MAX_MEMORY_WAIT_MILLIS)) {
                    if (reserved == null) {
                        LOG.log(Level.WARNING, "Closing connection from {0}: no memory for a request of {1} bytes",
                                connection.peer(), String.valueOf(length));
                        return;
                    }
                    byte[] request = readRequest(connection, frames, length);
                    start = System.nanoTime();
                    response = router.route(request, login, memory);
                    api = RequestRouter.apiOf(request);
                }
                if (login.isComplete()) {
                    connection.removeLimit(); // maybe this request completed the login
                }
                if (response != null) {
                    out.writeInt(response.size());
                    response.writeTo(out);
                    out.flush();
                }
                traffic.count(api, System.nanoTime() - start, length, response == null ? 0 : response.size());
            }
        }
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
