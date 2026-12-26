package broker.auth;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/** The client simply sends the password (RFC 4616), so this is only safe on encrypted connections. */
public final class PlainExchange implements Exchange {
    public static final String NAME = "PLAIN";

    /**
     * Checking a password takes a lot of computing time, and strangers can ask for it. So only some processors do this
     * at the same time, and the others stay free for users who are logged in.
     */
    private static final Semaphore CHECKS =
            new Semaphore(Math.max(1, Runtime.getRuntime().availableProcessors() / 4), true);
    private static final int MAX_WAIT_SECONDS = 10;

    private final Users users;
    private Credentials credentials;
    private String user;

    public PlainExchange(Users users) {
        this.users = users;
    }

    @Override
    public byte[] answer(byte[] message) throws LoginFailedException {
        // Another identity to act as, which can be empty, then the name and the password, separated by zero bytes.
        String[] parts = new String(message, StandardCharsets.UTF_8).split("\0", -1);
        if (parts.length != 3) {
            throw new LoginFailedException("Malformed message");
        }
        String name = parts[1];
        if (!parts[0].isEmpty() && !parts[0].equals(name)) {
            throw new LoginFailedException("Acting as another user is not supported");
        }
        if (!isCorrect(name, parts[2])) {
            throw new LoginFailedException("Unknown user or wrong password");
        }
        user = name;
        return new byte[0];
    }

    private boolean isCorrect(String name, String password) throws LoginFailedException {
        try {
            if (!CHECKS.tryAcquire(MAX_WAIT_SECONDS, TimeUnit.SECONDS)) {
                throw new LoginFailedException("Too many logins at the same time");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LoginFailedException("Interrupted");
        }
        try {
            credentials = users.find(name);
            return credentials.matches(password);
        } finally {
            CHECKS.release();
        }
    }

    @Override
    public String user() {
        return user;
    }

    @Override
    public boolean isValid() {
        return user != null && users.areCurrent(user, credentials);
    }
}
