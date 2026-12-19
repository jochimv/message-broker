package broker.net;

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

/** Accepts connections and serves each one on its own virtual thread. */
public final class BrokerServer implements AutoCloseable {
    private static final Logger LOG = System.getLogger(BrokerServer.class.getName());
    private static final long ACCEPT_RETRY_MILLIS = 100;
    /** Connections that may wait to be accepted. Java's default of 50 is too small when many clients start at once. */
    private static final int WAITING_CONNECTIONS = 1000;

    private final ServerSocket listener;
    private final int maxRequestBytes;
    private final Set<Socket> connections = ConcurrentHashMap.newKeySet();

    private BrokerServer(ServerSocket listener, int maxRequestBytes) {
        this.listener = listener;
        this.maxRequestBytes = maxRequestBytes;
    }

    /** Reserves the address. Clients wait until {@link #start}. Port 0 picks a free port, see {@link #port()}. */
    public static BrokerServer bind(String host, int port, int maxRequestBytes) throws IOException {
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
        return new BrokerServer(listener, maxRequestBytes);
    }

    /** Starts answering requests. */
    public void start(RequestRouter router) {
        // A platform thread, because virtual threads alone would not keep the process running.
        Thread.ofPlatform().name("acceptor").start(() -> acceptLoop(router));
    }

    public int port() {
        return listener.getLocalPort();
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
                connections.add(socket);
                if (listener.isClosed()) { // close() may have missed this one
                    closeQuietly(socket);
                }
                Thread.ofVirtual().name("connection-" + socket.getRemoteSocketAddress()).start(() -> serve(socket, router));
            } catch (IOException e) {
                if (!listener.isClosed()) {
                    LOG.log(Level.ERROR, "Cannot accept a connection", e);
                    pauseBeforeRetry();
                }
            }
        }
    }

    /** Handles one request at a time, which keeps the responses in request order. */
    private void serve(Socket socket, RequestRouter router) {
        String peer = String.valueOf(socket.getRemoteSocketAddress());
        try (socket) {
            socket.setTcpNoDelay(true);
            FrameReader frames = new FrameReader(new BufferedInputStream(socket.getInputStream()), maxRequestBytes);
            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
            byte[] request;
            while ((request = frames.readFrame()) != null) {
                byte[] response = router.route(request);
                if (response != null) {
                    out.writeInt(response.length);
                    out.write(response);
                    out.flush();
                }
            }
        } catch (ProtocolException e) {
            LOG.log(Level.WARNING, "Closing connection from {0}: {1}", peer, e.getMessage());
        } catch (IOException e) {
            LOG.log(Level.DEBUG, "Connection from {0} ended: {1}", peer, e.getMessage());
        } catch (RuntimeException e) {
            LOG.log(Level.ERROR, "Closing connection from " + peer + " after an internal error", e);
        } finally {
            connections.remove(socket);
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
