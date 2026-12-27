package broker.net;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import broker.auth.Users;
import broker.handler.BrokerIdentity;
import broker.handler.Stores;
import broker.log.LogSettings;
import broker.log.Retention;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.Socket;
import java.net.SocketException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Clients that send or read very slowly must not keep a connection forever. */
@Timeout(60)
class ConnectionLimitsTest {
    private static final int LOGIN_MILLIS = 500;
    /** ApiVersions version 0, which is answered even without a login. */
    private static final byte[] REQUEST = HexFormat.of().parseHex("0000000a0012000000000005ffff");

    @TempDir
    Path dir;

    private int maxPerAddress = 100;
    private Stores stores;
    private BrokerServer server;

    @BeforeEach
    void open() throws IOException {
        stores = Stores.open(dir.resolve("data"), LogSettings.flushAlways(1_000_000), 60_000);
    }

    @AfterEach
    void close() throws IOException {
        server.close();
        stores.close();
    }

    @Test
    void strangersCannotStayBySendingSlowly() throws Exception {
        start(users(), 30_000);
        long start = System.nanoTime();
        try (Socket socket = connect()) {
            socket.getOutputStream().write(new byte[] {0, 0, 3, 0}); // the length of a request that never ends
            while (stillOpen(socket, new byte[] {0})) {
                Thread.sleep(50);
            }
            assertTrue(System.nanoTime() - start >= LOGIN_MILLIS * 1_000_000L);
        }
    }

    @Test
    void strangersCannotStayBySendingHarmlessRequests() throws Exception {
        start(users(), 30_000);
        try (Socket socket = connect()) {
            while (stillOpen(socket, REQUEST)) {
                Thread.sleep(50);
            }
        }
    }

    @Test
    void clientsStayIfNoLoginIsNeeded() throws Exception {
        start(Security.NONE, 30_000);
        try (Socket socket = connect()) {
            Thread.sleep(3 * LOGIN_MILLIS);
            socket.getOutputStream().write(REQUEST);
            assertEquals(0, socket.getInputStream().read()); // the first byte of the answer
        }
    }

    @Test
    void clientsThatDoNotReadTheirAnswersAreClosed() throws Exception {
        start(Security.NONE, 1000);
        try (Socket socket = connect()) {
            Thread writer = Thread.ofVirtual().start(() -> {
                try {
                    while (true) {
                        socket.getOutputStream().write(REQUEST); // until both directions are full
                    }
                } catch (IOException e) {
                    // closed by the server
                }
            });
            writer.join();
            while (server.connectionCount() > 0) { // the time limit of the test ends this if it stays
                Thread.sleep(10);
            }
        }
    }

    @Test
    void oneAddressCannotTakeAllConnections() throws Exception {
        maxPerAddress = 2;
        start(Security.NONE, 30_000);
        try (Socket first = connect()) {
            assertAnswered(first);
            try (Socket second = connect()) {
                assertAnswered(second);
                try (Socket third = connect()) {
                    assertClosed(third);
                }
            }
            while (server.connectionCount() > 1) {
                Thread.sleep(10);
            }
            Thread.sleep(50); // the address is forgotten just after the connection
            try (Socket another = connect()) {
                assertAnswered(another);
            }
        }
    }

    @Test
    void strangersCannotTakeAllConnections() throws Exception {
        start(users(), 30_000);
        List<Socket> strangers = new ArrayList<>();
        try {
            for (int i = 0; i < 5; i++) { // half of all
                strangers.add(connect());
                assertAnswered(strangers.get(i));
            }
            try (Socket another = connect()) {
                assertClosed(another);
            }
        } finally {
            for (Socket socket : strangers) {
                socket.close();
            }
        }
        while (server.connectionCount() > 0) {
            Thread.sleep(10);
        }
        Thread.sleep(50);
        try (Socket another = connect()) {
            assertAnswered(another);
        }
    }

    private static void assertAnswered(Socket socket) throws IOException {
        socket.getOutputStream().write(REQUEST);
        int length = new DataInputStream(socket.getInputStream()).readInt();
        socket.getInputStream().skipNBytes(length);
    }

    private static void assertClosed(Socket socket) throws IOException {
        try {
            assertEquals(-1, socket.getInputStream().read());
        } catch (SocketException e) {
            // closed too
        }
    }

    private Security users() throws IOException {
        Path file = dir.resolve("users");
        Users.save(file, "ann", "secret");
        return new Security(null, Users.load(file), null);
    }

    private void start(Security security, int idleMillis) throws IOException {
        server = BrokerServer.bind("127.0.0.1", 0, new ConnectionLimits(1000, 10, idleMillis, LOGIN_MILLIS, maxPerAddress,
                ConnectionLimits.NO_LIMIT),
                security);
        server.start(new RequestRouter(new BrokerIdentity(0, "localhost", server.port()), stores, Retention.FOREVER));
    }

    private Socket connect() throws IOException {
        Socket socket = new Socket("127.0.0.1", server.port());
        socket.setSoTimeout(20_000);
        return socket;
    }

    private static boolean stillOpen(Socket socket, byte[] data) throws IOException {
        try {
            socket.getOutputStream().write(data);
            socket.getInputStream().skipNBytes(socket.getInputStream().available());
            return true;
        } catch (SocketException e) {
            return false;
        }
    }
}
