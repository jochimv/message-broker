package broker.net;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import broker.handler.BrokerIdentity;
import broker.handler.Stores;
import broker.log.LogSettings;
import broker.log.Retention;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.Socket;
import java.net.SocketException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.Date;
import java.util.HexFormat;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(60)
class TlsTest {
    /** ApiVersions version 0, with the correlation ID 5 and a null client ID. */
    private static final byte[] REQUEST = HexFormat.of().parseHex("0000000a0012000000000005ffff");

    @TempDir
    Path dir;

    private Path keyStore;
    private Tls tls;
    private Stores stores;
    private BrokerServer server;

    @BeforeEach
    void startServer() throws Exception {
        keyStore = TestKeys.create(dir);
        stores = Stores.open(dir.resolve("data"), LogSettings.flushAlways(1_000_000), 60_000);
        startServer(30_000); // the first handshake can take seconds when the computer is busy
    }

    private void startServer(int idleMillis) throws Exception {
        tls = Tls.load(keyStore, TestKeys.PASSWORD);
        server = BrokerServer.bind("127.0.0.1", 0, new ConnectionLimits(1000, 10, idleMillis),
                new Security(tls, null, null));
        server.start(new RequestRouter(new BrokerIdentity(0, "localhost", server.port()), stores, Retention.FOREVER));
    }

    @AfterEach
    void stopServer() throws IOException {
        server.close();
        stores.close();
    }

    @Test
    void answersEncryptedRequests() throws Exception {
        for (String version : new String[] {"TLSv1.2", "TLSv1.3"}) {
            try (SSLSocket socket = connect(version)) {
                for (int i = 0; i < 3; i++) {
                    assertAnswered(socket);
                }
                assertEquals(version, socket.getSession().getProtocol());
            }
        }
    }

    /** Agreeing on keys costs the broker more than the client, so one connection must not ask for it repeatedly. */
    @Test
    void keysAreAgreedOnOnlyOnce() throws Exception {
        try (SSLSocket socket = connect("TLSv1.2")) {
            assertAnswered(socket);
            assertThrows(IOException.class, () -> {
                socket.startHandshake();
                assertAnswered(socket);
            });
        }
    }

    @Test
    void clientsWithoutEncryptionAreClosedAndDisturbNobody() throws Exception {
        try (Socket plain = new Socket("127.0.0.1", server.port());
                Socket silent = new Socket("127.0.0.1", server.port());
                SSLSocket encrypted = connect("TLSv1.3")) {
            plain.getOutputStream().write(REQUEST);
            assertAnswered(encrypted);
            assertEndsWithoutAnswer(plain);
            assertAnswered(encrypted);
        }
    }

    @Test
    void clientsThatNeverSayAnythingAreClosed() throws Exception {
        server.close();
        startServer(300);
        try (Socket silent = new Socket("127.0.0.1", server.port())) {
            assertEndsWithoutAnswer(silent);
        }
    }

    /** Certificates end after some time, and replacing one must not disturb the clients. */
    @Test
    void aNewKeyIsUsedWithoutARestart() throws Exception {
        long now = System.currentTimeMillis();
        try (SSLSocket before = connect("TLSv1.3")) {
            assertAnswered(before);
            byte[] oldKey = Files.readAllBytes(keyStore);
            Date oldExpiry = tls.expiry();
            Files.delete(keyStore);
            tls.refresh(now);
            Files.writeString(keyStore, "half of a fi");
            tls.refresh(now);
            assertEquals(oldExpiry, tls.expiry());

            Files.delete(keyStore);
            TestKeys.create(dir);
            assertThrows(IOException.class, () -> { // the client only trusts the new key, which is not used yet
                try (SSLSocket socket = connect("TLSv1.3")) {
                    assertAnswered(socket);
                }
            });
            tls.refresh(now);
            try (SSLSocket socket = connect("TLSv1.3")) {
                assertAnswered(socket);
            }
            assertAnswered(before);

            Files.write(keyStore, oldKey);
            tls.refresh(now);
            assertEquals(oldExpiry, tls.expiry());
        }
    }

    @Test
    void unusableKeysAreRefused() throws Exception {
        assertThrows(IOException.class, () -> Tls.load(keyStore, "wrong"));
        assertThrows(IOException.class, () -> Tls.load(dir.resolve("missing"), TestKeys.PASSWORD));
        assertThrows(IOException.class, () -> Tls.load(Files.writeString(dir.resolve("text"), "text"), ""));
    }

    private SSLSocket connect(String version) throws Exception {
        KeyStore trusted = KeyStore.getInstance("PKCS12");
        trusted.load(null, null);
        try (InputStream in = Files.newInputStream(keyStore)) {
            KeyStore keys = KeyStore.getInstance("PKCS12");
            keys.load(in, TestKeys.PASSWORD.toCharArray());
            trusted.setCertificateEntry("broker", keys.getCertificate("broker"));
        }
        TrustManagerFactory trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trust.init(trusted);
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(null, trust.getTrustManagers(), null);
        SSLSocket socket = (SSLSocket) context.getSocketFactory().createSocket("127.0.0.1", server.port());
        SSLParameters parameters = socket.getSSLParameters();
        parameters.setEndpointIdentificationAlgorithm("HTTPS"); // checks the name in the certificate
        parameters.setProtocols(new String[] {version});
        socket.setSSLParameters(parameters);
        socket.setSoTimeout(10_000);
        return socket;
    }

    private static void assertAnswered(Socket socket) throws IOException {
        socket.getOutputStream().write(REQUEST);
        DataInputStream in = new DataInputStream(socket.getInputStream());
        byte[] response = in.readNBytes(in.readInt());
        assertEquals("000000050000", HexFormat.of().formatHex(response, 0, 6));
    }

    /** A TLS server may send an alert before it closes the connection. That is not an answer to the request. */
    private static void assertEndsWithoutAnswer(Socket socket) throws IOException {
        socket.setSoTimeout(10_000);
        byte[] received;
        try {
            received = socket.getInputStream().readAllBytes();
        } catch (SocketException reset) {
            return;
        }
        if (received.length > 0) {
            assertEquals(0x15, received[0]); // the type of an alert
        }
    }
}
