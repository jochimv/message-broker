package broker.group;

import broker.log.Disk;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import java.util.zip.CRC32C;

/**
 * The committed offsets of all consumer groups. Every commit is added to a journal file as one entry: its length,
 * a checksum and the offsets. When the journal holds mostly outdated entries, it is replaced by a new one with
 * only the current offsets.
 */
public final class OffsetStore implements AutoCloseable {
    private static final Logger LOG = System.getLogger(OffsetStore.class.getName());
    private static final int ENTRY_HEADER_BYTES = 8;
    private static final long DEFAULT_COMPACT_AFTER_BYTES = 1024 * 1024;

    private final Path file;
    private final long compactAfterBytes;
    private final ReentrantLock lock = new ReentrantLock();
    private final Map<String, Map<TopicPartition, CommittedOffset>> groups = new HashMap<>(); // guarded by lock
    private FileChannel journal; // guarded by lock
    private long journalBytes; // guarded by lock
    private long compactedBytes; // guarded by lock
    private boolean failed; // guarded by lock

    private OffsetStore(Path file, long compactAfterBytes) {
        this.file = file;
        this.compactAfterBytes = compactAfterBytes;
    }

    public static OffsetStore open(Path dataDir) throws IOException {
        return open(dataDir, DEFAULT_COMPACT_AFTER_BYTES);
    }

    static OffsetStore open(Path dataDir, long compactAfterBytes) throws IOException {
        Files.createDirectories(dataDir);
        OffsetStore store = new OffsetStore(dataDir.resolve("offsets.journal"), compactAfterBytes);
        store.load();
        store.compact();
        return store;
    }

    /** Returns null if the group has not committed an offset for this partition. */
    public CommittedOffset find(String group, TopicPartition partition) {
        lock.lock();
        try {
            return groups.getOrDefault(group, Map.of()).get(partition);
        } finally {
            lock.unlock();
        }
    }

    public Map<TopicPartition, CommittedOffset> findAll(String group) {
        lock.lock();
        try {
            return Map.copyOf(groups.getOrDefault(group, Map.of()));
        } finally {
            lock.unlock();
        }
    }

    /** Returns all groups with committed offsets. */
    public Set<String> groupIds() {
        lock.lock();
        try {
            return Set.copyOf(groups.keySet());
        } finally {
            lock.unlock();
        }
    }

    /** Stores the offsets, either all of them or none, and returns after they are on disk. */
    public void commit(String group, Map<TopicPartition, CommittedOffset> offsets) throws IOException {
        if (offsets.isEmpty()) {
            return;
        }
        byte[] entry = encode(group, offsets);
        lock.lock();
        try {
            requireUsable();
            try {
                write(journal, ByteBuffer.wrap(entry), journalBytes);
                journal.force(false);
                journalBytes += entry.length;
                apply(group, offsets);
                if (journalBytes > compactAfterBytes && journalBytes > 4 * compactedBytes) {
                    compact();
                }
            } catch (IOException e) {
                failed = true;
                throw e;
            }
        } finally {
            lock.unlock();
        }
    }

    /** Forgets the offsets of all groups for this topic, and returns after that is on disk. */
    public void deleteTopic(String topic) throws IOException {
        lock.lock();
        try {
            requireUsable();
            boolean changed = false;
            for (Map<TopicPartition, CommittedOffset> offsets : groups.values()) {
                changed |= offsets.keySet().removeIf(partition -> partition.topic().equals(topic));
            }
            if (!changed) {
                return;
            }
            groups.values().removeIf(Map::isEmpty);
            try {
                compact();
            } catch (IOException e) {
                failed = true;
                throw e;
            }
        } finally {
            lock.unlock();
        }
    }

    /** Forgets all offsets of the group, and returns after that is on disk. */
    public void deleteGroup(String group) throws IOException {
        lock.lock();
        try {
            requireUsable();
            if (groups.remove(group) != null) {
                try {
                    compact();
                } catch (IOException e) {
                    failed = true;
                    throw e;
                }
            }
        } finally {
            lock.unlock();
        }
    }

    private void requireUsable() throws IOException {
        if (failed) {
            throw new IOException("An earlier write to " + file + " failed. Restart the broker to use it again");
        }
    }

    private void apply(String group, Map<TopicPartition, CommittedOffset> offsets) {
        groups.computeIfAbsent(group, g -> new HashMap<>()).putAll(offsets);
    }

    /**
     * A crash can leave a half-written entry at the end, which was never confirmed. Reading stops at the first
     * damaged entry. If a broken disk damaged an earlier one, consumers read some messages again.
     */
    private void load() throws IOException {
        if (Files.notExists(file)) {
            return;
        }
        ByteBuffer data = ByteBuffer.wrap(Files.readAllBytes(file));
        while (data.remaining() >= ENTRY_HEADER_BYTES) {
            int start = data.position();
            int length = data.getInt();
            int crc = data.getInt();
            if (length < 0 || length > data.remaining()) {
                data.position(start);
                break;
            }
            byte[] content = new byte[length];
            data.get(content);
            if (crc != crcOf(content)) {
                data.position(start);
                break;
            }
            decode(content);
        }
        if (data.hasRemaining()) {
            LOG.log(Level.WARNING, "Ignoring " + data.remaining() + " damaged or incomplete bytes at the end of "
                    + file);
        }
    }

    /** Writes the current offsets to a new file and replaces the journal with it in one step. */
    private void compact() throws IOException {
        Path temporary = file.resolveSibling(file.getFileName() + ".tmp");
        long size = 0;
        try (FileChannel channel = FileChannel.open(temporary, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            for (Map.Entry<String, Map<TopicPartition, CommittedOffset>> group : groups.entrySet()) {
                byte[] entry = encode(group.getKey(), group.getValue());
                write(channel, ByteBuffer.wrap(entry), size);
                size += entry.length;
            }
            channel.force(true);
        }
        if (journal != null) {
            journal.close(); // Windows cannot replace an open file
        }
        Files.move(temporary, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        Disk.flushDirectory(file.toAbsolutePath().getParent());
        journal = FileChannel.open(file, StandardOpenOption.WRITE);
        journalBytes = size;
        compactedBytes = size;
    }

    private static void write(FileChannel channel, ByteBuffer data, long position) throws IOException {
        while (data.hasRemaining()) {
            position += channel.write(data, position);
        }
    }

    private static byte[] encode(String group, Map<TopicPartition, CommittedOffset> offsets) {
        ByteArrayOutputStream content = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(content)) {
            out.writeUTF(group);
            out.writeInt(offsets.size());
            for (Map.Entry<TopicPartition, CommittedOffset> entry : offsets.entrySet()) {
                out.writeUTF(entry.getKey().topic());
                out.writeInt(entry.getKey().partition());
                out.writeLong(entry.getValue().offset());
                out.writeBoolean(entry.getValue().metadata() != null);
                if (entry.getValue().metadata() != null) {
                    out.writeUTF(entry.getValue().metadata());
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e); // only if a string is far longer than the protocol allows
        }
        byte[] bytes = content.toByteArray();
        return ByteBuffer.allocate(ENTRY_HEADER_BYTES + bytes.length)
                .putInt(bytes.length).putInt(crcOf(bytes)).put(bytes).array();
    }

    private void decode(byte[] content) throws IOException {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(content))) {
            String group = in.readUTF();
            int count = in.readInt();
            Map<TopicPartition, CommittedOffset> offsets = new HashMap<>();
            for (int i = 0; i < count; i++) {
                TopicPartition partition = new TopicPartition(in.readUTF(), in.readInt());
                long offset = in.readLong();
                offsets.put(partition, new CommittedOffset(offset, in.readBoolean() ? in.readUTF() : null));
            }
            apply(group, offsets);
        }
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
        lock.lock();
        try {
            failed = true;
            journal.close();
        } finally {
            lock.unlock();
        }
    }
}
