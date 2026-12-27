package broker.log;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.zip.CRC32C;

/**
 * A file with entries that are only added at the end: the length, a checksum and the content of each. When it
 * holds mostly outdated entries, it is replaced by a new file with only the current ones.
 *
 * <p>Not thread-safe. After a failed write it refuses further ones, because it is unknown what is on the disk.
 */
public final class Journal implements AutoCloseable {
    private static final Logger LOG = System.getLogger(Journal.class.getName());
    private static final int ENTRY_HEADER_BYTES = 8;

    private final Path file;
    private final long compactAfterBytes;
    private FileChannel channel;
    private long bytes;
    private long compactedBytes;
    private boolean failed;

    /** Lists the entries that are still needed. */
    public interface CurrentEntries {
        List<byte[]> get();
    }

    public interface EntryReader {
        void accept(byte[] content) throws IOException;
    }

    /** @param compactAfterBytes a smaller file is never replaced */
    public Journal(Path file, long compactAfterBytes) {
        this.file = file;
        this.compactAfterBytes = compactAfterBytes;
    }

    /**
     * Reads all entries. A crash can leave a half-written one at the end, which was never confirmed. Reading stops
     * at the first damaged entry. Call {@link #replace} afterwards, before adding entries.
     *
     * @param reader gets one entry after the other, because the whole file may not fit in memory
     */
    public void read(EntryReader reader) throws IOException {
        if (Files.notExists(file)) {
            return;
        }
        long remaining = Files.size(file);
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(Files.newInputStream(file)))) {
            while (remaining >= ENTRY_HEADER_BYTES) {
                int length = in.readInt();
                int crc = in.readInt();
                if (length < 0 || length > remaining - ENTRY_HEADER_BYTES) {
                    break;
                }
                byte[] content = new byte[length];
                in.readFully(content);
                if (crc != crcOf(content)) {
                    break;
                }
                reader.accept(content);
                remaining -= ENTRY_HEADER_BYTES + length;
            }
        }
        if (remaining > 0) {
            LOG.log(Level.WARNING, "Ignoring " + remaining + " damaged or incomplete bytes at the end of " + file);
        }
    }

    /** Adds an entry and returns after it is on disk. */
    public void add(byte[] content) throws IOException {
        addAll(List.of(content));
    }

    /** Adds entries and returns after all are on disk. A crash can leave only the first ones. */
    void addAll(List<byte[]> contents) throws IOException {
        requireUsable();
        boolean stored = false;
        try {
            long end = bytes;
            for (byte[] content : contents) {
                ByteBuffer entry = encode(content);
                int size = entry.remaining();
                write(channel, entry, end);
                end += size;
            }
            channel.force(false);
            bytes = end;
            stored = true;
        } finally {
            failed |= !stored;
        }
    }

    /** Replaces the file if most of it is probably outdated. */
    public void compactIfNeeded(CurrentEntries current) throws IOException {
        if (bytes > compactAfterBytes && bytes > 4 * compactedBytes) {
            replace(current.get());
        }
    }

    /** Replaces the file in one step with a new one that has only these entries. */
    public void replace(List<byte[]> entries) throws IOException {
        requireUsable();
        try {
            Path temporary = file.resolveSibling(file.getFileName() + ".tmp");
            long size = 0;
            try (FileChannel target = FileChannel.open(temporary, StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
                for (byte[] content : entries) {
                    ByteBuffer entry = encode(content);
                    int entrySize = entry.remaining();
                    write(target, entry, size);
                    size += entrySize;
                }
                target.force(true);
            }
            if (channel != null) {
                channel.close(); // Windows cannot replace an open file
            }
            Files.move(temporary, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            Disk.flushDirectory(file.toAbsolutePath().getParent());
            channel = FileChannel.open(file, StandardOpenOption.WRITE);
            bytes = size;
            compactedBytes = size;
        } catch (IOException e) {
            failed = true;
            throw e;
        }
    }

    /** @throws IOException if an earlier write failed or the journal is closed */
    public void requireUsable() throws IOException {
        if (failed) {
            throw new IOException("An earlier write to " + file + " failed. Restart the broker to use it again");
        }
    }

    private static void write(FileChannel target, ByteBuffer data, long position) throws IOException {
        while (data.hasRemaining()) {
            position += target.write(data, position);
        }
    }

    private static ByteBuffer encode(byte[] content) {
        return ByteBuffer.allocate(ENTRY_HEADER_BYTES + content.length)
                .putInt(content.length).putInt(crcOf(content)).put(content).flip();
    }

    private static int crcOf(byte[] content) {
        CRC32C crc = new CRC32C();
        // The length is included, because the checksum of nothing is 0 and zeros would look like valid entries.
        crc.update(ByteBuffer.allocate(Integer.BYTES).putInt(0, content.length));
        crc.update(content);
        return (int) crc.getValue();
    }

    @Override
    public void close() throws IOException {
        failed = true;
        if (channel != null) {
            channel.close();
        }
    }
}
