package broker.auth;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.SecureRandom;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

/** The users that may connect, from a file with one line for each: the name, a colon and the {@link Credentials}. */
public final class Users {
    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9._@-]{1,100}");

    private final Map<String, Credentials> credentials;
    /** Hides which names exist: unknown ones get an invented salt that does not change until the next start. */
    private final byte[] secret = new byte[32];

    private Users(Map<String, Credentials> credentials) {
        this.credentials = credentials;
        new SecureRandom().nextBytes(secret);
    }

    /** @throws IOException if the file cannot be read or has an invalid line */
    public static Users load(Path file) throws IOException {
        Map<String, Credentials> credentials = new TreeMap<>();
        int number = 0;
        for (String line : Files.readAllLines(file)) {
            number++;
            if (line.isBlank() || line.startsWith("#")) {
                continue;
            }
            int colon = line.indexOf(':');
            try {
                String name = line.substring(0, Math.max(0, colon));
                requireValidName(name);
                if (credentials.put(name, Credentials.parse(line.substring(colon + 1).trim())) != null) {
                    throw new IllegalArgumentException("The user appears twice");
                }
            } catch (IllegalArgumentException e) {
                throw new IOException("Line " + number + " of " + file + " is invalid: " + e.getMessage());
            }
        }
        return new Users(credentials);
    }

    /** Adds the user to the file, or changes the password. Creates the file if there is none. */
    public static void save(Path file, String name, String password) throws IOException {
        requireValidName(name);
        if (password.isEmpty()) {
            throw new IllegalArgumentException("The password is empty");
        }
        Map<String, Credentials> all = new TreeMap<>(Files.exists(file) ? load(file).credentials : Map.of());
        all.put(name, Credentials.create(password));
        StringBuilder content = new StringBuilder();
        all.forEach((user, value) -> content.append(user).append(':').append(value.toText()).append('\n'));

        Path temporary = file.resolveSibling(file.getFileName() + ".tmp");
        Files.deleteIfExists(temporary);
        boolean posix = file.getFileSystem().supportedFileAttributeViews().contains("posix");
        FileAttribute<?>[] onlyForOwner = posix
                ? new FileAttribute<?>[] {PosixFilePermissions.asFileAttribute(
                        PosixFilePermissions.fromString("rw-------"))}
                : new FileAttribute<?>[0];
        Files.createFile(temporary, onlyForOwner);
        Files.write(temporary, content.toString().getBytes(StandardCharsets.UTF_8));
        Files.move(temporary, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    private static void requireValidName(String name) {
        if (!NAME.matcher(name).matches()) {
            throw new IllegalArgumentException("A user name has 1 to 100 letters, digits and . _ @ -");
        }
    }

    public int count() {
        return credentials.size();
    }

    /** For an unknown user, no password matches the result. */
    Credentials find(String name) {
        Credentials found = credentials.get(name);
        return found != null ? found : Credentials.impossible(name, secret);
    }
}
