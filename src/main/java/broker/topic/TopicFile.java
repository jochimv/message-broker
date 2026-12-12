package broker.topic;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.zip.CRC32C;

/**
 * The list of topics on disk. A text file: a format line, one "name partitions" line per topic, and a
 * checksum line covering everything above it.
 */
final class TopicFile {
    private static final String FORMAT_LINE = "topics 1\n";
    private static final String CHECKSUM_PREFIX = "crc32c ";
    private static final boolean WINDOWS = File.separatorChar == '\\';

    private final Path file;

    TopicFile(Path dataDir) {
        this.file = dataDir.resolve("topics.meta");
    }

    /**
     * Returns no topics if the file does not exist yet.
     *
     * @throws IOException if the file cannot be read or is damaged. It is never silently ignored, because
     *     that would lose topics.
     */
    List<Topic> load() throws IOException {
        if (Files.notExists(file)) {
            return List.of();
        }
        String text = new String(Files.readAllBytes(file), StandardCharsets.ISO_8859_1);
        int checksumStart = text.lastIndexOf(CHECKSUM_PREFIX);
        if (checksumStart < 0) {
            throw damaged("it has no checksum");
        }
        String content = text.substring(0, checksumStart);
        if (!text.substring(checksumStart).equals(checksumLine(content))) {
            throw damaged("the checksum does not match");
        }
        if (!content.startsWith(FORMAT_LINE)) {
            throw damaged("unknown format");
        }
        List<Topic> topics = new ArrayList<>();
        for (String line : content.substring(FORMAT_LINE.length()).lines().toList()) {
            int space = line.indexOf(' ');
            try {
                topics.add(new Topic(line.substring(0, space), Integer.parseInt(line.substring(space + 1))));
            } catch (IllegalArgumentException | IndexOutOfBoundsException e) {
                throw damaged("bad line: " + line);
            }
        }
        return topics;
    }

    /** Replaces the file in one step, so a crash leaves either the old or the new list. */
    void save(Collection<Topic> topics) throws IOException {
        StringBuilder content = new StringBuilder(FORMAT_LINE);
        for (Topic topic : topics) {
            content.append(topic.name()).append(' ').append(topic.partitionCount()).append('\n');
        }
        content.append(checksumLine(content.toString()));

        Path temporary = file.resolveSibling(file.getFileName() + ".tmp");
        try (FileChannel channel = FileChannel.open(temporary, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            ByteBuffer bytes = ByteBuffer.wrap(content.toString().getBytes(StandardCharsets.ISO_8859_1));
            while (bytes.hasRemaining()) {
                channel.write(bytes);
            }
            channel.force(true);
        }
        Files.move(temporary, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        flushDirectory(file.toAbsolutePath().getParent());
    }

    /** Makes the rename itself durable. Windows cannot open a directory for this. */
    private static void flushDirectory(Path directory) throws IOException {
        if (WINDOWS) {
            return;
        }
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    private static String checksumLine(String content) {
        CRC32C crc = new CRC32C();
        crc.update(content.getBytes(StandardCharsets.ISO_8859_1));
        return CHECKSUM_PREFIX + String.format("%08x", crc.getValue()) + "\n";
    }

    private IOException damaged(String reason) {
        return new IOException("Topic list " + file + " is damaged: " + reason);
    }
}
