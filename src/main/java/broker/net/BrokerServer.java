package broker.net;

import broker.handler.Login;
import broker.handler.ResponseMemory;
import broker.protocol.ApiKey;
import broker.protocol.ByteWriter;
import broker.protocol.ProtocolException;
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

    private final ServerSocket listener;
    private final ConnectionLimits limits;
    private final Security security;
    private final RequestMemory requestMemory = new RequestMemory(Runtime.getRuntime().maxMemory() / 4);
    private final ResponseMemory responseMemory = new ResponseMemory(Runtime.getRuntime().maxMemory() / 4);
    private final Traffic traffic = new Traffic();
    private final Set<Socket> connections = ConcurrentHashMap.newKeySet();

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
        Thread.ofPlatform().name("acceptor").start(() -> acceptLoop(router));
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
        for (Socket socket : connections) {
            closeQuietly(socket);
        }
    }

    private void acceptLoop(RequestRouter router) {
        while (!listener.isClosed()) {
            try {
                Socket socket = listener.accept();
                if (connections.size() >= limits.maxConnections()) {
                    LOG.log(Level.WARNING, "Refusing {0}: there are already {1} connections",
                            socket.getRemoteSocketAddress(), String.valueOf(limits.maxConnections()));
                    closeQuietly(socket);
                    continue;
                }
                connections.add(socket);
                if (listener.isClosed()) { // close() may have missed this one
                    closeQuietly(socket);
                }
                Thread.ofVirtual().name("connection-" + socket.getRemoteSocketAddress())
                        .start(() -> serve(socket, router));
            } catch (IOException e) {
                if (!listener.isClosed()) {
                    LOG.log(Level.ERROR, "Cannot accept a connection", e);
                    pauseBeforeRetry();
                }
            }
        }
    }

    /** Handles one request at a time, which keeps the responses in request order. */
    private void serve(Socket accepted, RequestRouter router) {
        String peer = String.valueOf(accepted.getRemoteSocketAddress());
        Tls tls = security.tls();
        Login login = security.users() == null ? Login.notNeeded()
                : Login.required(security.users(), tls != null, peer);
        try (accepted; Socket socket = tls == null ? accepted : tls.encrypt(accepted)) {
            accepted.setTcpNoDelay(true);
            accepted.setSoTimeout(limits.idleMillis()); // only limits reading, not the time a request takes
            FrameReader frames = new FrameReader(new BufferedInputStream(socket.getInputStream()));
            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
            while (!login.hasFailed()) {
                // Strangers cannot make the broker reserve much memory.
                int length = frames.readLength(login.isComplete() ? limits.maxRequestBytes()
                        : Math.min(limits.maxRequestBytes(), MAX_BYTES_BEFORE_LOGIN));
                if (length == -1) {
                    return;
                }
                try (ResponseMemory.Share memory = responseMemory.newShare()) {
                    ByteWriter response;
                    ApiKey api;
                    long start;
                    try (RequestMemory.Reservation reserved = requestMemory.reserve(length, MAX_MEMORY_WAIT_MILLIS)) {
                        if (reserved == null) {
                            LOG.log(Level.WARNING, "Closing connection from {0}: no memory for a request of {1} bytes",
                                    peer, String.valueOf(length));
                            return;
                        }
                        if (RequestMemory.isLarge(length)) { // others may be waiting for the memory
                            accepted.setSoTimeout(Math.min(limits.idleMillis(), MAX_PAUSE_MILLIS));
                        }
                        byte[] request = frames.readBody(length);
                        accepted.setSoTimeout(limits.idleMillis());
                        start = System.nanoTime();
                        response = router.route(request, login, memory);
                        api = RequestRouter.apiOf(request);
                    }
                    if (response != null) {
                        out.writeInt(response.size());
                        response.writeTo(out);
                        out.flush();
                    }
                    traffic.count(api, System.nanoTime() - start, length, response == null ? 0 : response.size());
                }
            }
        } catch (ProtocolException e) {
            LOG.log(Level.WARNING, "Closing connection from {0}: {1}", peer, e.getMessage());
        } catch (SSLException e) {
            LOG.log(Level.WARNING, "No encrypted connection with {0}: {1}", peer, e.getMessage());
        } catch (IOException e) {
            LOG.log(Level.DEBUG, "Connection from {0} ended: {1}", peer, e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException e) {
            LOG.log(Level.ERROR, "Closing connection from " + peer + " after an internal error", e);
        } finally {
            connections.remove(accepted);
        }
    }

    private static void pauseBeforeRetry() {
        try {
            Thread.sleep(ACCEPT_RETRY_MILLIS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void closeQuietly(Socket socket) {
        try {
            socket.close();
        } catch (IOException e) {
            LOG.log(Level.DEBUG, "Cannot close a connection", e);
        }
    }
}
