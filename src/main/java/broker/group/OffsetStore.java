package broker.group;

import broker.log.Journal;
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
 * offsets deletes the group. If a broken disk
 * damages the journal, consumers read some messages again.
 */
public final class OffsetStore implements AutoCloseable {
    private static final long DEFAULT_COMPACT_AFTER_BYTES = 1024 * 1024;

    private final ReentrantLock lock = new ReentrantLock();
    private final Map<String, Map<TopicPartition, CommittedOffset>> groups = new HashMap<>(); // guarded by lock
    private final Map<String, Long> lastUses = new HashMap<>(); // System.nanoTime() for each group, guarded by lock
    private final Journal journal; // guarded by lock
    private volatile boolean closed;

    private OffsetStore(Journal journal) {
        this.journal = journal;
    }

    public static OffsetStore open(Path dataDir) throws IOException {
        return open(dataDir, DEFAULT_COMPACT_AFTER_BYTES);
    }

    static OffsetStore open(Path dataDir, long compactAfterBytes) throws IOException {
        Files.createDirectories(dataDir);
        OffsetStore store = new OffsetStore(new Journal(dataDir.resolve("offsets.journal"), compactAfterBytes));
        for (byte[] entry : store.journal.read()) {
            store.decode(entry);
        }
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

    /** Stores the offsets, either all of them or none, and returns after they are on disk. */
    public void commit(String group, Map<TopicPartition, CommittedOffset> offsets) throws IOException {
        if (offsets.isEmpty()) {
            return;
        }
        byte[] entry = encode(group, offsets);
        lock.lock();
        try {
            journal.add(entry);
            apply(group, offsets);
            journal.compactIfNeeded(this::currentEntries);
        } finally {
            lock.unlock();
        }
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

    boolean isClosed() {
        return closed;
    }

    private void apply(String group, Map<TopicPartition, CommittedOffset> offsets) {
        if (offsets.isEmpty()) {
            groups.remove(group);
            lastUses.remove(group);
        } else {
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
