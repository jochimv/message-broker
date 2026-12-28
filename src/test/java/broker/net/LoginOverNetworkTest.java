package broker.net;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import broker.auth.Users;
import broker.handler.BrokerIdentity;
import broker.handler.Login;
import broker.handler.ResponseMemory;
import broker.handler.Stores;
import broker.log.LogSettings;
import broker.log.Retention;
import broker.protocol.ProtocolException;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.Socket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Sends login requests byte by byte as documented. The python checks do the same with real clients. */
@Timeout(60)
class LoginOverNetworkTest {
    private static final String HEADER = " 00000007 ffff "; // correlation ID and no client ID
    private static final String METADATA = "0003 0001" + HEADER + "00000000";
    private static final String API_VERSIONS = "0012 0000" + HEADER;
    private static final String PLAIN = "0011 0001" + HEADER + "0005 504c41494e";
    private static final String SCRAM = "0011 0001" + HEADER + "000d 534352414d2d5348412d323536";
    /** An empty message, and a login that does not expire. */
    private static final String NOTHING_ELSE = "00000000" + "0000000000000000";
    private static final String BOTH = "00000002 000d 534352414d2d5348412d323536 0005 504c41494e";

    @TempDir
    Path dir;

    private Stores stores;
    private BrokerServer server;
    private RequestRouter router;

    @BeforeEach
    void start() throws Exception {
        Path file = dir.resolve("users");
        Users.save(file, "ann", "right");
        stores = Stores.open(dir.resolve("data"), LogSettings.flushAlways(1_000_000), 60_000);
        server = BrokerServer.bind("127.0.0.1", 0, new ConnectionLimits(1_000_000, 10, 10_000),
                new Security(null, Users.load(file), null));
        router = new RequestRouter(new BrokerIdentity(0, "localhost", server.port()), stores, Retention.FOREVER);
        server.start(router);
    }

    @AfterEach
    void stop() throws IOException {
        server.close();
        stores.close();
    }

    @Test
    void withoutALoginOnlyTheVersionsAreAnswered() throws IOException {
        try (Socket socket = connect()) {
            assertTrue(send(socket, API_VERSIONS).startsWith("000000070000"));
            assertEquals("closed", send(socket, METADATA));
        }
        try (Socket socket = connect()) {
            send(socket, SCRAM);
            assertEquals("closed", send(socket, METADATA));
        }
    }

    @Test
    void strangersCannotSendLargeRequests() throws IOException {
        try (Socket socket = connect()) {
            socket.getOutputStream().write(HexFormat.of().parseHex("00010001"));
            assertEquals("closed", receive(socket));
        }
    }

    @Test
    void passwordsAreNotAcceptedWithoutEncryption() throws IOException {
        try (Socket socket = connect()) {
            // error 33, and the only mechanism that is possible
            assertEquals(hex("00000007 0021 00000001 000d 534352414d2d5348412d323536"), send(socket, PLAIN));
            assertEquals(hex("00000007 0022 0010") + utf8("Not expected now") + NOTHING_ELSE,
                    send(socket, authenticate("\0ann\0right")));
            assertTrue(send(socket, SCRAM).startsWith("000000070000")); // it can still choose the other one
        }
    }

    @Test
    void failedLoginIsAnsweredAndClosesTheConnection() throws IOException {
        try (Socket socket = connect()) {
            send(socket, SCRAM);
            assertTrue(send(socket, authenticate("n,,n=ann,r=abc")).startsWith("000000070000ffff"));
            assertEquals(hex("00000007 003a 000c") + utf8("Login failed") + NOTHING_ELSE,
                    send(socket, authenticate("c=biws,r=abc,p=YWJj")));
            assertEquals("closed", receive(socket));
        }
    }

    @Test
    void correctPasswordOpensTheRest() throws Exception {
        var login = Login.required(Users.load(dir.resolve("users")), null, true, "test");
        assertEquals(hex("00000007 0000" + BOTH), route(PLAIN, login));
        assertEquals(hex("00000007 0000 ffff 00000000 0000000000000000"), route(authenticate("\0ann\0right"), login));
        assertTrue(route(METADATA, login).length() > 20);
        assertEquals(hex("00000007 0022 00000000"), route(PLAIN, login)); // once is enough
    }

    @Test
    void removedUserCannotContinue() throws Exception {
        Path file = dir.resolve("users");
        Users users = Users.load(file);
        var login = Login.required(users, null, true, "test");
        route(PLAIN, login);
        route(authenticate("\0ann\0right"), login);
        Files.writeString(file, "");
        users.refresh();
        assertThrows(ProtocolException.class, () -> route(METADATA, login));
    }

    private String route(String request, Login login) {
        return HexFormat.of().formatHex(router.route(HexFormat.of().parseHex(hex(request)), login,
                new ResponseMemory(Long.MAX_VALUE).newShare(), RequestMemoryTest.none()).toByteArray());
    }

    private static String authenticate(String message) {
        String content = utf8(message);
        return "0024 0001" + HEADER + HexFormat.of().toHexDigits(content.length() / 2) + content;
    }

    private Socket connect() throws IOException {
        Socket socket = new Socket("127.0.0.1", server.port());
        socket.setSoTimeout(5_000);
        return socket;
    }

    private static String send(Socket socket, String request) throws IOException {
        String body = hex(request);
        socket.getOutputStream().write(
                HexFormat.of().parseHex(HexFormat.of().toHexDigits(body.length() / 2) + body));
        return receive(socket);
    }

    private static String receive(Socket socket) throws IOException {
        DataInputStream in = new DataInputStream(socket.getInputStream());
        try {
            int first = in.read();
            if (first < 0) {
                return "closed";
            }
            int length = first << 24 | in.readUnsignedByte() << 16 | in.readUnsignedShort();
            return HexFormat.of().formatHex(in.readNBytes(length));
        } catch (SocketException reset) {
            return "closed";
        }
    }

    private static String hex(String spaced) {
        return spaced.replace(" ", "");
    }

    private static String utf8(String text) {
        return HexFormat.of().formatHex(text.getBytes(StandardCharsets.UTF_8));
    }
}
