package broker.group;

import broker.log.Journal;
import broker.log.JournalWriter;
import broker.util.MemoryLimit;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The committed offsets of all consumer groups. Every commit becomes one entry of a journal file. An entry without
 * offsets deletes the group. If a broken disk damages the journal, consumers read some messages again.
 */
public final class OffsetStore implements AutoCloseable {
    private static final long DEFAULT_COMPACT_AFTER_BYTES = 1024 * 1024;
    /** About how much memory these need, besides the text in them. */
    private static final int GROUP_BYTES = 300;
    private static final int OFFSET_BYTES = 200;

    private final ReentrantLock lock = new ReentrantLock();
    private final Map<String, Map<TopicPartition, CommittedOffset>> groups = new HashMap<>(); // guarded by lock
    private final Map<String, Long> lastUses = new HashMap<>(); // System.nanoTime() for each group, guarded by lock
    private final MemoryLimit memory;
    private final Journal journal; // guarded by lock
    private final JournalWriter writer;
    private volatile boolean closed;

    private OffsetStore(Journal journal, MemoryLimit memory) {
        this.memory = memory;
        this.journal = journal;
        this.writer = new JournalWriter(journal, lock, this::currentEntries);
    }

    public static OffsetStore open(Path dataDir) throws IOException {
        return open(dataDir, DEFAULT_COMPACT_AFTER_BYTES, MemoryLimit.partOfAll("committed offsets", 8));
    }

    static OffsetStore open(Path dataDir, long compactAfterBytes, MemoryLimit memory) throws IOException {
        Files.createDirectories(dataDir);
        OffsetStore store = new OffsetStore(new Journal(dataDir.resolve("offsets.journal"), compactAfterBytes), memory);
        store.journal.read(store::decode);
        store.journal.replace(store.currentEntries());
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

    /**
     * Stores the offsets, either all of them or none, and returns after they are on disk.
     *
     * @throws OffsetsFullException if there is no memory for them
     */
    public void commit(String group, Map<TopicPartition, CommittedOffset> offsets) throws IOException {
        if (offsets.isEmpty()) {
            return;
        }
        requireRoom(group, offsets);
        writer.add(encode(group, offsets), () -> apply(group, offsets));
    }

    /** Stores offsets even if there are too many. This is for the ones that somebody was already promised. */
    public void commitPromised(String group, Map<TopicPartition, CommittedOffset> offsets) throws IOException {
        if (!offsets.isEmpty()) {
            writer.add(encode(group, offsets), () -> apply(group, offsets));
        }
    }

    private void requireRoom(String group, Map<TopicPartition, CommittedOffset> offsets) throws OffsetsFullException {
        // The lock is held while others write to the disk. Waiting for it here would keep this commit from being
        // written together with others, so it is only used if necessary.
        if (memory.hasPlentyOfRoom(sizeOf(group, offsets))) {
            return;
        }
        lock.lock();
        try {
            if (!memory.hasRoom(growth(group, offsets), !groups.containsKey(group))) {
                throw new OffsetsFullException();
            }
        } finally {
            lock.unlock();
        }
    }

    /** Returns how much more memory is needed after adding these offsets. */
    private long growth(String group, Map<TopicPartition, CommittedOffset> added) {
        Map<TopicPartition, CommittedOffset> known = groups.get(group);
        long bytes = known == null ? sizeOf(group) : 0;
        for (Map.Entry<TopicPartition, CommittedOffset> entry : added.entrySet()) {
            CommittedOffset before = known == null ? null : known.get(entry.getKey());
            bytes += sizeOf(entry.getKey(), entry.getValue()) - (before == null ? 0 : sizeOf(entry.getKey(), before));
        }
        return bytes;
    }

    private static long sizeOf(String group) {
        return GROUP_BYTES + group.length();
    }

    private static long sizeOf(TopicPartition partition, CommittedOffset offset) {
        return OFFSET_BYTES + partition.topic().length() + (offset.metadata() == null ? 0 : offset.metadata().length());
    }

    /** Returns the size of a group with all its offsets. */
    private static long sizeOf(String group, Map<TopicPartition, CommittedOffset> offsets) {
        long bytes = sizeOf(group);
        for (Map.Entry<TopicPartition, CommittedOffset> entry : offsets.entrySet()) {
            bytes += sizeOf(entry.getKey(), entry.getValue());
        }
        return bytes;
    }

    private void countAgain() {
        long bytes = 0;
        for (Map.Entry<String, Map<TopicPartition, CommittedOffset>> group : groups.entrySet()) {
            bytes += sizeOf(group.getKey(), group.getValue());
        }
        memory.change(bytes - memory.used());
    }

    /** Forgets the offsets of all groups for this topic, and returns after that is on disk. */
    public void deleteTopic(String topic) throws IOException {
        lock.lock();
        try {
            journal.requireUsable();
            boolean changed = false;
            for (Map<TopicPartition, CommittedOffset> offsets : groups.values()) {
                changed |= offsets.keySet().removeIf(partition -> partition.topic().equals(topic));
            }
            if (changed) {
                groups.values().removeIf(Map::isEmpty);
                lastUses.keySet().retainAll(groups.keySet());
                countAgain();
                journal.replace(currentEntries());
            }
        } finally {
            lock.unlock();
        }
    }

    /** Forgets all offsets of the group, and returns after that is on disk. */
    public void deleteGroup(String group) throws IOException {
        lock.lock();
        try {
            journal.requireUsable();
            if (groups.containsKey(group)) {
                journal.add(encode(group, Map.of()));
                apply(group, Map.of());
                journal.compactIfNeeded(this::currentEntries);
            }
        } finally {
            lock.unlock();
        }
    }

    /** Forgets the offsets of the group for these partitions, and returns after that is on disk. */
    public void delete(String group, Set<TopicPartition> partitions) throws IOException {
        lock.lock();
        try {
            journal.requireUsable();
            Map<TopicPartition, CommittedOffset> offsets = groups.get(group);
            if (offsets != null && offsets.keySet().removeAll(partitions)) {
                if (offsets.isEmpty()) {
                    groups.remove(group);
                    lastUses.remove(group);
                }
                countAgain();
                journal.replace(currentEntries());
            }
        } finally {
            lock.unlock();
        }
    }

    void markUsed(String group, long nowNanos) {
        lock.lock();
        try {
            lastUses.computeIfPresent(group, (id, before) -> nowNanos);
        } finally {
            lock.unlock();
        }
    }

    boolean isUnusedFor(String group, long nanos, long nowNanos) {
        lock.lock();
        try {
            Long lastUse = lastUses.get(group);
            return lastUse != null && nowNanos - lastUse > nanos;
        } finally {
            lock.unlock();
        }
    }

    public boolean isClosed() {
        return closed;
    }

    private void apply(String group, Map<TopicPartition, CommittedOffset> offsets) {
        if (offsets.isEmpty()) {
            Map<TopicPartition, CommittedOffset> removed = groups.remove(group);
            lastUses.remove(group);
            if (removed != null) {
                memory.change(-sizeOf(group, removed));
            }
        } else {
            memory.change(growth(group, offsets));
            groups.computeIfAbsent(group, g -> new HashMap<>()).putAll(offsets);
            lastUses.put(group, System.nanoTime());
        }
    }

    private List<byte[]> currentEntries() {
        return groups.entrySet().stream().map(group -> encode(group.getKey(), group.getValue())).toList();
    }

    private static byte[] encode(String group, Map<TopicPartition, CommittedOffset> offsets) {
        ByteArrayOutputStream content = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(content)) {
            out.writeUTF(group);
            write(out, offsets);
        } catch (IOException e) {
            throw new UncheckedIOException(e); // only if a string is far longer than the protocol allows
        }
        return content.toByteArray();
    }

    /** Writes offsets in the format of the journal, which other journals can use too. */
    public static void write(DataOutputStream out, Map<TopicPartition, CommittedOffset> offsets) throws IOException {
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
    }

    public static Map<TopicPartition, CommittedOffset> read(DataInputStream in) throws IOException {
        int count = in.readInt();
        Map<TopicPartition, CommittedOffset> offsets = new HashMap<>();
        for (int i = 0; i < count; i++) {
            TopicPartition partition = new TopicPartition(in.readUTF(), in.readInt());
            long offset = in.readLong();
            offsets.put(partition, new CommittedOffset(offset, in.readBoolean() ? in.readUTF() : null));
        }
        return offsets;
    }

    private void decode(byte[] content) throws IOException {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(content))) {
            apply(in.readUTF(), read(in));
        }
    }

    @Override
    public void close() throws IOException {
        lock.lock();
        closed = true;
        try {
            journal.close();
        } finally {
            lock.unlock();
        }
    }
}
