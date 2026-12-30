package broker.net;

import static org.junit.jupiter.api.Assertions.assertEquals;

import broker.handler.BrokerIdentity;
import broker.handler.Stores;
import broker.log.LogSettings;
import broker.log.Retention;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.Socket;
import java.net.SocketException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Talks to a running server over real sockets. */
@Timeout(30)
class BrokerServerTest {
    /** Fewer than the 200 that Windows lets wait. It refuses further ones itself if the server is slow to accept. */
    private static final int MAX_CONNECTIONS = 100;
    private static final int IDLE_MILLIS = 1500;
    private static final ConnectionLimits LIMITS = new ConnectionLimits(1000, MAX_CONNECTIONS, IDLE_MILLIS);
    /** The supported list: entry count, then key, minimum and maximum version of each entry. */
    private static final String APIS = ("00000020 0000 0003 0008 0001 0004 000b 0002 0001 0005 0003 0001 0008 "
            + "0008 0002 0007 0009 0001 0005 000a 0000 0002 000b 0000 0005 "
            + "000c 0000 0003 000d 0000 0003 000e 0000 0003 000f 0000 0004 0010 0000 0002 0011 0001 0001 "
            + "0012 0000 0003 0013 0002 0004 0014 0001 0003 0015 0000 0001 0016 0000 0001 0018 0000 0002 0019 0000 0002 "
            + "001a 0000 0002 001c 0000 0003 0020 0001 0003 0023 0002 0004 0024 0000 0001 0025 0000 0001 "
            + "002a 0000 0001 002c 0000 0000 002f 0000 0000 0041 0000 0000 0042 0000 0001").replace(" ", "");

    @TempDir
    Path dir;

    private Stores stores;
    private BrokerServer server;

    @BeforeEach
    void startServer() throws IOException {
        server = BrokerServer.bind("127.0.0.1", 0, LIMITS, Security.NONE);
        stores = Stores.open(dir, LogSettings.flushAlways(1_000_000), 60_000);
        server.start(new RequestRouter(new BrokerIdentity(0, "localhost", server.port()), stores, Retention.FOREVER));
    }

    @AfterEach
    void stopServer() throws IOException {
        server.close();
        stores.close();
    }

    @Test
    void answersARequestSplitAcrossManyWrites() throws Exception {
        try (Socket socket = connect()) {
            socket.setTcpNoDelay(true);
            for (byte b : request(1)) {
                socket.getOutputStream().write(b);
                Thread.sleep(2);
            }
            assertAnswered(socket, 1);
        }
    }

    @Test
    void answersSeveralRequestsFromOneWriteInOrder() throws IOException {
        ByteArrayOutputStream requests = new ByteArrayOutputStream();
        for (int id = 0; id < 100; id++) {
            requests.writeBytes(request(id));
        }
        try (Socket socket = connect()) {
            socket.getOutputStream().write(requests.toByteArray());
            for (int id = 0; id < 100; id++) {
                assertAnswered(socket, id);
            }
        }
    }

    @Test
    void connectionStaysOpenAfterAnUnsupportedVersion() throws IOException {
        try (Socket socket = connect()) {
            socket.getOutputStream().write(bytes("0000000a 0012 0063 00000005 ffff"));
            assertEquals("000000050023" + APIS, readResponse(socket));
            socket.getOutputStream().write(request(6));
            assertAnswered(socket, 6);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "000003e9",                         // one byte over the limit
            "7fffffff",
            "ffffffff",                         // negative length
            "00000000",                         // no header
            "0000000a 03e7 0000 00000001 ffff", // unknown API key
            "474554202f20485454502f312e310d0a"  // "GET / HTTP/1.1"
    })
    void closesTheConnectionOnBadInput(String hex) throws IOException {
        try (Socket healthy = connect(); Socket broken = connect()) {
            broken.getOutputStream().write(bytes(hex));
            assertClosedWithoutAnswer(broken);

            healthy.getOutputStream().write(request(2));
            assertAnswered(healthy, 2);
        }
    }

    @Test
    void survivesRandomGarbageAndClientsThatDisappear() throws IOException {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        for (int i = 0; i < 200; i++) {
            byte[] garbage = new byte[1 + random.nextInt(200)];
            random.nextBytes(garbage);
            try (Socket socket = connect()) {
                socket.getOutputStream().write(garbage);
            }
            if (i % 50 == 49) { // also gives the server time to accept the others, see MAX_CONNECTIONS
                try (Socket socket = connect()) {
                    socket.getOutputStream().write(request(i));
                    assertAnswered(socket, i);
                }
            }
        }
    }

    @Test
    void manyClientsCanConnectBeforeTheServerAcceptsThem() throws IOException {
        List<Socket> clients = new ArrayList<>();
        try (BrokerServer notStarted = BrokerServer.bind("127.0.0.1", 0, LIMITS, Security.NONE)) {
            for (int i = 0; i < 150; i++) {
                clients.add(new Socket("127.0.0.1", notStarted.port()));
            }
        } finally {
            for (Socket client : clients) {
                client.close();
            }
        }
    }

    @Test
    void tooManyConnectionsAreRefusedUntilOthersClose() throws Exception {
        List<Socket> clients = new ArrayList<>();
        try {
            for (int i = 0; i < MAX_CONNECTIONS; i++) {
                clients.add(connect());
            }
            try (Socket refused = connect()) {
                assertClosedWithoutAnswer(refused);
            }
            clients.get(0).getOutputStream().write(request(7));
            assertAnswered(clients.get(0), 7);
        } finally {
            for (Socket client : clients) {
                client.close();
            }
        }
        while (true) { // the server needs a moment to notice; the class timeout ends this if it never does
            try (Socket socket = connect()) {
                socket.getOutputStream().write(request(8));
                assertAnswered(socket, 8);
                return;
            } catch (IOException e) {
                Thread.sleep(20);
            }
        }
    }

    @Test
    void idleConnectionsAreClosedButActiveOnesStay() throws Exception {
        try (Socket idle = connect(); Socket active = connect()) {
            long end = System.nanoTime() + 2 * IDLE_MILLIS * 1_000_000L;
            for (int i = 0; System.nanoTime() < end; i++) {
                active.getOutputStream().write(request(i));
                assertAnswered(active, i);
                Thread.sleep(50);
            }
            idle.setSoTimeout(1); // already closed by now
            assertClosedWithoutAnswer(idle);
        }
    }

    @Test
    void closingTheServerClosesOpenConnections() throws IOException {
        try (Socket socket = connect()) {
            socket.getOutputStream().write(request(4));
            assertAnswered(socket, 4);
            server.close();
            assertClosedWithoutAnswer(socket);
        }
    }

    private Socket connect() throws IOException {
        Socket socket = new Socket("127.0.0.1", server.port());
        socket.setSoTimeout(10_000);
        return socket;
    }

    /** ApiVersions version 0 with a null client ID. */
    private static byte[] request(int correlationId) {
        return bytes("0000000a 0012 0000 " + HexFormat.of().toHexDigits(correlationId) + " ffff");
    }

    private static void assertAnswered(Socket socket, int correlationId) throws IOException {
        assertEquals(HexFormat.of().toHexDigits(correlationId) + "0000" + APIS, readResponse(socket));
    }

    private static String readResponse(Socket socket) throws IOException {
        // Unbuffered, so bytes of the next response stay in the socket.
        DataInputStream in = new DataInputStream(socket.getInputStream());
        byte[] response = new byte[in.readInt()];
        in.readFully(response);
        return HexFormat.of().formatHex(response);
    }

    /** A close with unread input arrives as a reset instead of a normal end of stream. Both are fine. */
    private static void assertClosedWithoutAnswer(Socket socket) throws IOException {
        int result;
        try {
            result = socket.getInputStream().read();
        } catch (SocketException reset) {
            result = -1;
        }
        assertEquals(-1, result);
    }

    private static byte[] bytes(String hex) {
        return HexFormat.of().parseHex(hex.replace(" ", ""));
    }
}
