package broker.auth;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.List;

/** The users that may connect, from a {@link UserFile} with the {@link Credentials} of each. */
public final class Users {
    private final UserFile<Credentials> file;
    /** Hides which names exist: unknown ones get an invented salt that does not change until the next start. */
    private final byte[] secret = new byte[32];

    private Users(UserFile<Credentials> file) {
        this.file = file;
        new SecureRandom().nextBytes(secret);
    }

    /** @throws IOException if the file cannot be read or has an invalid line */
    public static Users load(Path file) throws IOException {
        return new Users(new UserFile<>(file, Credentials::parse));
    }

    /** Reads the file again, see {@link UserFile#refresh}. */
    public void refresh() {
        file.refresh();
    }

    /** Whether somebody who logged in with these credentials could still do that. */
    boolean areCurrent(String name, Credentials used) {
        return file.find(name) == used;
    }

    /**
     * Adds the user to the file, or changes the password. Creates the file if there is none.
     * The other lines stay as they are, also comments.
     */
    public static void save(Path file, String name, String password) throws IOException {
        UserFile.requireValidName(name);
        if (password.isEmpty()) {
            throw new IllegalArgumentException("The password is empty");
        }
        List<String> lines = new ArrayList<>();
        if (Files.exists(file)) {
            load(file); // does not touch a file with mistakes
            lines.addAll(Files.readAllLines(file));
        }
        String changed = name + ":" + Credentials.create(password).toText();
        int index = 0;
        while (index < lines.size() && !lines.get(index).startsWith(name + ":")) {
            index++;
        }
        if (index < lines.size()) {
            lines.set(index, changed);
        } else {
            lines.add(changed);
        }

        Path temporary = file.resolveSibling(file.getFileName() + ".tmp");
        Files.deleteIfExists(temporary);
        boolean posix = file.getFileSystem().supportedFileAttributeViews().contains("posix");
        FileAttribute<?>[] onlyForOwner = posix
                ? new FileAttribute<?>[] {PosixFilePermissions.asFileAttribute(
                        PosixFilePermissions.fromString("rw-------"))}
                : new FileAttribute<?>[0];
        Files.createFile(temporary, onlyForOwner);
        Files.write(temporary, (String.join("\n", lines) + "\n").getBytes(StandardCharsets.UTF_8));
        Files.move(temporary, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    public int count() {
        return file.count();
    }

    /** For an unknown user, no password matches the result. */
    Credentials find(String name) {
        Credentials found = file.find(name);
        return found != null ? found : Credentials.impossible(name, secret);
    }
}
