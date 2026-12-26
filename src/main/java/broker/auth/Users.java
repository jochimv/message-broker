package broker.auth;

import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * The users that may connect, from a file with one line for each: the name, a colon and the {@link Credentials}. While
 * the broker runs, changes in the file are noticed by {@link #refresh}.
 */
public final class Users {
    private static final Logger LOG = System.getLogger(Users.class.getName());
    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9._@-]{1,100}");

    private final Path file;
    /** Never modified, only replaced. Credentials that stay the same also stay the same object. */
    private volatile Map<String, Credentials> credentials;
    /** What the latest refresh found, or null if the file could not be read. Only used by the thread that does it. */
    private byte[] content;
    /** Hides which names exist: unknown ones get an invented salt that does not change until the next start. */
    private final byte[] secret = new byte[32];

    private Users(Path file, byte[] content, Map<String, Credentials> credentials) {
        this.file = file;
        this.content = content;
        this.credentials = credentials;
        new SecureRandom().nextBytes(secret);
    }

    /** @throws IOException if the file cannot be read or has an invalid line */
    public static Users load(Path file) throws IOException {
        byte[] content = Files.readAllBytes(file);
        return new Users(file, content, parse(file, content));
    }

    private static Map<String, Credentials> parse(Path file, byte[] content) throws IOException {
        Map<String, Credentials> credentials = new TreeMap<>();
        int number = 0;
        for (String line : new String(content, StandardCharsets.UTF_8).lines().toList()) {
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
        return credentials;
    }

    /** Reads the file again. If it is invalid now, the users stay as they were, and the log says why. */
    public void refresh() {
        byte[] before = content;
        try {
            content = Files.readAllBytes(file);
            if (Arrays.equals(content, before)) {
                return;
            }
            Map<String, Credentials> changed = parse(file, content);
            changed.replaceAll((name, value) -> {
                Credentials old = credentials.get(name);
                return old != null && old.toText().equals(value.toText()) ? old : value;
            });
            credentials = changed;
            LOG.log(Level.INFO, "Read {0} again. It has {1} users", file, String.valueOf(changed.size()));
        } catch (IOException e) {
            if (content == before) { // it could not be read
                content = null;
            }
            if (content != before) { // only once, not each time
                LOG.log(Level.ERROR, "Keeping the users as they were: " + e);
            }
        }
    }

    /** Whether somebody who logged in with these credentials could still do that. */
    boolean areCurrent(String name, Credentials used) {
        return credentials.get(name) == used;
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
