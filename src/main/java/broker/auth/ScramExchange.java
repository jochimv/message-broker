package broker.auth;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * SCRAM-SHA-256 (RFC 5802 and RFC 7677). Client and broker prove to each other that they know the password, or
 * something calculated from it, without sending it. Somebody who listens cannot use what was sent to log in.
 */
public final class ScramExchange implements Exchange {
    public static final String NAME = "SCRAM-SHA-256";
    private static final int NONCE_BYTES = 18;
    /** The start says that the client does not bind the login to the encryption, which we do not support. */
    private static final Pattern FIRST = Pattern.compile(
            "([ny],(?:a=([^,]*))?,)(n=([^,]+),r=([\\x21-\\x2B\\x2D-\\x7E]+)(?:,.*)?)");
    private static final Pattern FINAL = Pattern.compile("(c=([^,]+),r=([^,]+)(?:,.*)?),p=([^,]+)");

    private final Users users;
    private final String ownNonce;
    private String name;
    private Credentials credentials;
    private String clientStart;
    private String clientFirst;
    private String serverFirst;
    private String nonce;
    private String user;

    public ScramExchange(Users users) {
        this(users, randomNonce());
    }

    ScramExchange(Users users, String ownNonce) {
        this.users = users;
        this.ownNonce = ownNonce;
    }

    private static String randomNonce() {
        byte[] random = new byte[NONCE_BYTES];
        new SecureRandom().nextBytes(random);
        return Base64.getEncoder().encodeToString(random);
    }

    @Override
    public byte[] answer(byte[] message) throws LoginFailedException {
        if (user != null) {
            throw new LoginFailedException("The login is already complete");
        }
        String text = new String(message, StandardCharsets.UTF_8);
        return (serverFirst == null ? answerFirst(text) : answerFinal(text)).getBytes(StandardCharsets.UTF_8);
    }

    private String answerFirst(String message) throws LoginFailedException {
        Matcher matcher = FIRST.matcher(message);
        if (!matcher.matches()) {
            throw new LoginFailedException("Malformed first message");
        }
        clientStart = matcher.group(1);
        clientFirst = matcher.group(3);
        name = matcher.group(4).replace("=2C", ",").replace("=3D", "=");
        String actAs = matcher.group(2);
        if (actAs != null && !actAs.equals(matcher.group(4))) {
            throw new LoginFailedException("Acting as another user is not supported");
        }
        credentials = users.find(name);
        nonce = matcher.group(5) + ownNonce;
        serverFirst = "r=" + nonce + ",s=" + Base64.getEncoder().encodeToString(credentials.salt()) + ",i="
                + credentials.iterations();
        return serverFirst;
    }

    private String answerFinal(String message) throws LoginFailedException {
        Matcher matcher = FINAL.matcher(message);
        if (!matcher.matches()) {
            throw new LoginFailedException("Malformed second message");
        }
        byte[] proof;
        String start;
        try {
            start = new String(Base64.getDecoder().decode(matcher.group(2)), StandardCharsets.UTF_8);
            proof = Base64.getDecoder().decode(matcher.group(4));
        } catch (IllegalArgumentException e) {
            throw new LoginFailedException("Malformed second message");
        }
        if (!start.equals(clientStart) || !matcher.group(3).equals(nonce)) {
            throw new LoginFailedException("The second message does not belong to the first one");
        }
        String everything = clientFirst + "," + serverFirst + "," + matcher.group(1);
        byte[] signature = Credentials.hmac(credentials.storedKey(), everything);
        if (proof.length != signature.length) {
            throw new LoginFailedException("Malformed second message");
        }
        byte[] clientKey = new byte[proof.length];
        for (int i = 0; i < clientKey.length; i++) {
            clientKey[i] = (byte) (proof[i] ^ signature[i]);
        }
        if (!MessageDigest.isEqual(Credentials.hash(clientKey), credentials.storedKey())) {
            throw new LoginFailedException("Unknown user or wrong password");
        }
        user = name;
        return "v=" + Base64.getEncoder().encodeToString(Credentials.hmac(credentials.serverKey(), everything));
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
