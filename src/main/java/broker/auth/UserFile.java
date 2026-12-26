package broker.auth;

import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.regex.Pattern;

/**
 * A file with one line for each user: the name, a colon and a text about the user. Empty lines and those that start
 * with # are ignored. While the broker runs, {@link #refresh} notices changes.
 */
final class UserFile<T> {
    private static final Logger LOG = System.getLogger(UserFile.class.getName());
    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9._@-]{1,100}");

    private record Entry<T>(String text, T value) {
    }

    private final Path file;
    private final Function<String, T> parser;
    /** Never modified, only replaced. */
    private volatile Map<String, Entry<T>> entries;
    /** What the latest refresh found, or null if the file could not be read. Only used by the thread that does it. */
    private byte[] content;

    /**
     * @param parser throws an {@link IllegalArgumentException} if the text about a user is invalid
     * @throws IOException if the file cannot be read or has an invalid line
     */
    UserFile(Path file, Function<String, T> parser) throws IOException {
        this.file = file;
        this.parser = parser;
        this.content = Files.readAllBytes(file);
        this.entries = parse(Map.of());
    }

    private Map<String, Entry<T>> parse(Map<String, Entry<T>> before) throws IOException {
        Map<String, Entry<T>> result = new TreeMap<>();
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
                String text = line.substring(colon + 1).trim();
                Entry<T> old = before.get(name);
                Entry<T> entry = old != null && old.text.equals(text) ? old : new Entry<>(text, parser.apply(text));
                if (result.put(name, entry) != null) {
                    throw new IllegalArgumentException("The user appears twice");
                }
            } catch (IllegalArgumentException e) {
                throw new IOException("Line " + number + " of " + file + " is invalid: " + e.getMessage());
            }
        }
        return Collections.unmodifiableMap(result);
    }

    static void requireValidName(String name) {
        if (!NAME.matcher(name).matches()) {
            throw new IllegalArgumentException("A user name has 1 to 100 letters, digits and . _ @ -");
        }
    }

    /** Reads the file again. If it is invalid now, everything stays as it was, and the log says why. */
    void refresh() {
        byte[] before = content;
        try {
            content = Files.readAllBytes(file);
            if (Arrays.equals(content, before)) {
                return;
            }
            entries = parse(entries);
            LOG.log(Level.INFO, "Read {0} again. It has {1} users", file, String.valueOf(entries.size()));
        } catch (IOException e) {
            if (content == before) { // it could not be read
                content = null;
            }
            if (content != before) { // only once, not each time
                LOG.log(Level.ERROR, "Ignoring a change: " + e);
            }
        }
    }

    /** Returns null for an unknown user. If the line of a user has not changed, this is still the same object. */
    T find(String name) {
        Entry<T> entry = entries.get(name);
        return entry == null ? null : entry.value;
    }

    /** What the lines say, by user. */
    Map<String, String> texts() {
        Map<String, String> texts = new TreeMap<>();
        entries.forEach((name, entry) -> texts.put(name, entry.text));
        return texts;
    }
}
