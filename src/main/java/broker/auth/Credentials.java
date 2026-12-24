package broker.auth;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * What the broker knows about the password of a user: enough to check it, but not enough to log in with it. The
 * calculations are those of SCRAM-SHA-256 (RFC 5802 and RFC 7677).
 */
record Credentials(int iterations, byte[] salt, byte[] storedKey, byte[] serverKey) {
    /** Makes guessing passwords from a stolen file slow. Clients do this work each time they connect. */
    private static final int ITERATIONS = 50_000;
    private static final int SALT_BYTES = 16;
    private static final int HASH_BYTES = 32;
    private static final Pattern TEXT = Pattern.compile("SCRAM-SHA-256\\$(\\d{1,9}):([^$]+)\\$([^:]+):(.+)");

    static Credentials create(String password) {
        byte[] salt = new byte[SALT_BYTES];
        new SecureRandom().nextBytes(salt);
        return create(password, salt, ITERATIONS);
    }

    static Credentials create(String password, byte[] salt, int iterations) {
        byte[] saltedPassword = stretch(password.getBytes(StandardCharsets.UTF_8), salt, iterations);
        return new Credentials(iterations, salt, hash(hmac(saltedPassword, "Client Key")),
                hmac(saltedPassword, "Server Key"));
    }

    /** Returns credentials that nobody has the password for, with the same salt whenever the name is the same. */
    static Credentials impossible(String name, byte[] secret) {
        byte[] salt = new byte[SALT_BYTES];
        System.arraycopy(hmac(secret, name), 0, salt, 0, SALT_BYTES);
        byte[] random = new byte[HASH_BYTES];
        new SecureRandom().nextBytes(random);
        return new Credentials(ITERATIONS, salt, random, random);
    }

    boolean matches(String password) {
        return MessageDigest.isEqual(storedKey, create(password, salt, iterations).storedKey);
    }

    /** The format that PostgreSQL uses too. */
    String toText() {
        Base64.Encoder base64 = Base64.getEncoder();
        return "SCRAM-SHA-256$" + iterations + ":" + base64.encodeToString(salt) + "$"
                + base64.encodeToString(storedKey) + ":" + base64.encodeToString(serverKey);
    }

    /** @throws IllegalArgumentException if the text has a different format */
    static Credentials parse(String text) {
        Matcher matcher = TEXT.matcher(text);
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Unknown format");
        }
        Base64.Decoder base64 = Base64.getDecoder();
        Credentials result = new Credentials(Integer.parseInt(matcher.group(1)), base64.decode(matcher.group(2)),
                base64.decode(matcher.group(3)), base64.decode(matcher.group(4)));
        if (result.iterations == 0 || result.salt.length == 0 || result.storedKey.length != HASH_BYTES
                || result.serverKey.length != HASH_BYTES) {
            throw new IllegalArgumentException("Invalid length");
        }
        return result;
    }

    /** PBKDF2 with a result of one block. */
    private static byte[] stretch(byte[] password, byte[] salt, int iterations) {
        Mac mac = mac(password);
        mac.update(salt);
        byte[] block = mac.doFinal(new byte[] {0, 0, 0, 1});
        byte[] result = block.clone();
        for (int i = 1; i < iterations; i++) {
            block = mac.doFinal(block);
            for (int j = 0; j < result.length; j++) {
                result[j] ^= block[j];
            }
        }
        return result;
    }

    static byte[] hmac(byte[] key, String text) {
        return mac(key).doFinal(text.getBytes(StandardCharsets.UTF_8));
    }

    private static Mac mac(byte[] key) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            // An empty password is refused by SecretKeySpec, but a zero byte gives the same result in HMAC.
            mac.init(new SecretKeySpec(key.length == 0 ? new byte[1] : key, "HmacSHA256"));
            return mac;
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Every Java runtime has this algorithm", e);
        }
    }

    static byte[] hash(byte[] data) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(data);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Every Java runtime has this algorithm", e);
        }
    }
}
