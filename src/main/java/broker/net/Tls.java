package broker.net;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.concurrent.TimeUnit;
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

    private static final Logger LOG = System.getLogger(Tls.class.getName());
    private static final long WARNING_MILLIS = TimeUnit.DAYS.toMillis(30);
    private static final long MILLIS_BETWEEN_WARNINGS = TimeUnit.DAYS.toMillis(1);

    /** What the key file contains. */
    private record Keys(SSLSocketFactory sockets, Date expiry) {
    }

    private final Path file;
    private final char[] password;
    private volatile Keys keys;
    // Only used by the thread that refreshes.
    private byte[] content;
    private long nextWarningMillis;

    private Tls(Path file, char[] password) throws IOException {
        this.file = file;
        this.password = password;
        this.content = Files.readAllBytes(file);
        this.keys = parse();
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
        return new Tls(keyStore, password.toCharArray());
    }

    private Keys parse() throws IOException {
        try {
            KeyStore store = KeyStore.getInstance("PKCS12");
            store.load(new ByteArrayInputStream(content), password);
            Date expiry = null;
            for (String alias : Collections.list(store.aliases())) {
                if (store.isKeyEntry(alias) && store.getCertificate(alias) instanceof X509Certificate certificate
                        && (expiry == null || certificate.getNotAfter().before(expiry))) {
                    expiry = certificate.getNotAfter();
                }
            }
            if (expiry == null) {
                throw new IOException(file + " has no private key with a certificate");
            }
            KeyManagerFactory factory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            factory.init(store, password);
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(factory.getKeyManagers(), null, null);
            return new Keys(context.getSocketFactory(), expiry);
        } catch (GeneralSecurityException e) {
            throw new IOException("Cannot use the key in " + file, e);
        }
    }

    /**
     * Uses the content of the file for new connections if it has changed. If it cannot be used, the old key stays and
     * the log says why. Also warns when the certificate ends soon, because then all clients refuse to connect.
     *
     * @param nowMillis the current time
     */
    public void refresh(long nowMillis) {
        byte[] before = content;
        try {
            byte[] current = Files.readAllBytes(file);
            if (!Arrays.equals(current, before)) {
                content = current;
                keys = parse();
                nextWarningMillis = 0;
                LOG.log(Level.INFO, "Read {0} again. New connections use the new certificate", file);
            }
        } catch (IOException e) {
            if (content != before) { // only once for each content
                LOG.log(Level.ERROR, "Ignoring a change: " + e);
            }
        }
        if (nowMillis >= nextWarningMillis && nowMillis > expiry().getTime() - WARNING_MILLIS) {
            nextWarningMillis = nowMillis + MILLIS_BETWEEN_WARNINGS;
            LOG.log(Level.WARNING, "The certificate in {0} is only valid until {1}. Clients refuse it afterwards", file,
                    expiry().toInstant());
        }
    }

    Date expiry() {
        return keys.expiry;
    }

    /** Adds encryption to an accepted connection. The first read or write waits for the client to agree on a key. */
    Socket encrypt(Socket accepted) throws IOException {
        SSLSocket socket = (SSLSocket) keys.sockets.createSocket(accepted, null, true);
        socket.setUseClientMode(false);
        socket.setEnabledProtocols(VERSIONS);
        return socket;
    }
}
