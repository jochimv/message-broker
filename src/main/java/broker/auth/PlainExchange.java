package broker.auth;

import java.nio.charset.StandardCharsets;

/** The client simply sends the password (RFC 4616), so this is only safe on encrypted connections. */
public final class PlainExchange implements Exchange {
    public static final String NAME = "PLAIN";

    private final Users users;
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
        if (!users.find(name).matches(parts[2])) {
            throw new LoginFailedException("Unknown user or wrong password");
        }
        user = name;
        return new byte[0];
    }

    @Override
    public String user() {
        return user;
    }
}
