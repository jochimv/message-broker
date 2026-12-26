package broker.net;

import java.io.IOException;
import java.io.InputStream;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.util.Collections;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;

/** Encrypts connections, and proves to clients who the broker is. */
public final class Tls {
    private static final String[] VERSIONS = {"TLSv1.3", "TLSv1.2"};

    static {
        // Java allows clients of TLS 1.2 to agree on new keys as often as they want, which costs us computing time.
        // It reads this only once, so it has to be set before the first use.
        setIfMissing("jdk.tls.rejectClientInitiatedRenegotiation", "true");
    }

    private final SSLSocketFactory sockets;

    private Tls(SSLSocketFactory sockets) {
        this.sockets = sockets;
    }

    private static void setIfMissing(String name, String value) {
        if (System.getProperty(name) == null) {
            System.setProperty(name, value);
        }
    }

    /**
     * @param keyStore a PKCS #12 file with the private key and certificate of the broker
     * @throws IOException if it cannot be read, for example because the password is wrong
     */
    public static Tls load(Path keyStore, String password) throws IOException {
        try (InputStream in = Files.newInputStream(keyStore)) {
            KeyStore keys = KeyStore.getInstance("PKCS12");
            keys.load(in, password.toCharArray());
            boolean hasKey = false;
            for (String alias : Collections.list(keys.aliases())) {
                hasKey |= keys.isKeyEntry(alias);
            }
            if (!hasKey) {
                throw new IOException(keyStore + " has no private key");
            }
            KeyManagerFactory factory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            factory.init(keys, password.toCharArray());
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(factory.getKeyManagers(), null, null);
            return new Tls(context.getSocketFactory());
        } catch (GeneralSecurityException e) {
            throw new IOException("Cannot use the key in " + keyStore, e);
        }
    }

    /** Adds encryption to an accepted connection. The first read or write waits for the client to agree on a key. */
    Socket encrypt(Socket accepted) throws IOException {
        SSLSocket socket = (SSLSocket) sockets.createSocket(accepted, null, true);
        socket.setUseClientMode(false);
        socket.setEnabledProtocols(VERSIONS);
        return socket;
    }
}
