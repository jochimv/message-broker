package broker.net;

import broker.util.PeerLog;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.net.InetAddress;
import java.net.Socket;
import java.util.concurrent.TimeUnit;

/**
 * An open connection. Sockets only limit how long a single read takes, so a client could stay forever by sending one
 * byte from time to time, or by never reading its answers. This adds limits that {@link BrokerServer} enforces.
 */
final class Connection {
    private static final Logger LOG = System.getLogger(Connection.class.getName());
    private static final int WRITE_BYTES = 64 * 1024;

    private record Limit(long deadline, String reason) {
    }

    private final Socket socket;
    private final String peer;
    private volatile Limit limit; // null if there is none now. Only changed by the thread that serves it

    Connection(Socket socket) {
        this.socket = socket;
        this.peer = String.valueOf(socket.getRemoteSocketAddress());
    }

    Socket socket() {
        return socket;
    }

    InetAddress address() {
        return socket.getInetAddress();
    }

    /** The address and port of the client, for the log. */
    String peer() {
        return peer;
    }

    /** Closes the connection after this time, unless the limit is changed or removed before. */
    void closeAfter(long millis, String reason) {
        limit = new Limit(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis), reason);
    }

    void removeLimit() {
        limit = null;
    }

    void closeIfOverdue(long nowNanos) {
        Limit current = limit;
        if (current != null && nowNanos - current.deadline >= 0) {
            if (!socket.isClosed()) {
                PeerLog.warn(LOG, "Closing connection from {0}: {1}", peer, current.reason);
            }
            close();
        }
    }

    void close() {
        try {
            socket.close();
        } catch (IOException e) {
            LOG.log(Level.DEBUG, "Cannot close a connection", e);
        }
    }

    /** Returns a stream that closes the connection if the client accepts nothing for this long. */
    OutputStream limitWaiting(OutputStream out, long millis) {
        return new OutputStream() {
            @Override
            public void write(int value) throws IOException {
                write(new byte[] {(byte) value}, 0, 1);
            }

            @Override
            public void write(byte[] bytes, int offset, int length) throws IOException {
                for (int done = 0; done < length; ) {
                    int size = Math.min(WRITE_BYTES, length - done);
                    Limit outer = limit;
                    closeAfter(millis, "it does not read its answers");
                    if (outer != null && outer.deadline - limit.deadline < 0) {
                        limit = outer;
                    }
                    try {
                        out.write(bytes, offset + done, size);
                    } finally {
                        limit = outer;
                    }
                    done += size;
                }
            }

            @Override
            public void flush() throws IOException {
                out.flush();
            }
        };
    }
}
