package broker.topic;

import broker.log.Disk;
import broker.log.LogSettings;
import broker.log.PartitionLog;
import broker.log.Retention;
import broker.util.Background;
import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.channels.ClosedChannelException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;

/**
 * Finds the log of a partition. Existing logs are opened at startup, so damage is reported right away. The log
 * of an unused partition is created on first use, so that creating a large topic stays cheap.
 */
public final class PartitionLogs implements AutoCloseable {
    private static final Logger LOG = System.getLogger(PartitionLogs.class.getName());

    /** More would mostly wait for the disk. */
    private static final int MAX_OPENING_THREADS = 8;

    /** A key needs about 128 bytes during a compaction. All keys together may use a sixteenth of the memory. */
    private static final int MAX_COMPACTION_KEYS =
            Math.clamp(Runtime.getRuntime().maxMemory() / 16 / 128, 1000, 100_000_000);

    private record Key(String topic, int partition) {
    }

    private final Path dataDir;
    private final TopicRegistry topics;
    private final LogSettings settings;
    private final Map<Key, PartitionLog> open = new ConcurrentHashMap<>();
    private final ReentrantLock openLock = new ReentrantLock();
    private final Map<Key, String> refused = new HashMap<>(); // guarded by openLock
    private boolean closed; // guarded by openLock

    private PartitionLogs(Path dataDir, TopicRegistry topics, LogSettings settings) {
        this.dataDir = dataDir;
        this.settings = settings;
        this.topics = topics;
    }

    /** Opens the existing logs. A damaged one is reported and stays unavailable; the others keep working. */
    public static PartitionLogs open(Path dataDir, TopicRegistry topics, LogSettings settings) {
        PartitionLogs logs = new PartitionLogs(dataDir, topics, settings);
        // Opening a log checks all its messages, so several are opened at the same time.
        int threads = Math.clamp(Runtime.getRuntime().availableProcessors(), 1, MAX_OPENING_THREADS);
        try (ExecutorService executor = Executors.newFixedThreadPool(threads)) {
            for (Topic topic : topics.all()) {
                for (int partition = 0; partition < topic.partitionCount(); partition++) {
                    Key key = new Key(topic.name(), partition);
                    if (Files.exists(logs.directory(key))) {
                        executor.execute(() -> logs.openExisting(key));
                    }
                }
            }
        } // waits until all are open
        if (!settings.flushesEveryAppend()) {
            logs.runRegularly("flusher", settings.flushIntervalMillis(), PartitionLogs::flush);
        }
        return logs;
    }

    /** Only for the start, when nobody else uses the logs yet. */
    private void openExisting(Key key) {
        try {
            open.put(key, PartitionLog.open(directory(key), settings));
        } catch (IOException | RuntimeException e) {
            LOG.log(Level.ERROR, "Partition {0}-{1} is unavailable: {2}", key.topic, String.valueOf(key.partition), e);
            openLock.lock();
            try {
                refused.put(key, String.valueOf(e.getMessage()));
            } finally {
                openLock.unlock();
            }
        }
    }

    /**
     * Deletes old messages in the background from now on.
     *
     * @param ofBroker applies to topics without their own settings
     */
    public void deleteOldMessagesRegularly(Retention ofBroker, long intervalMillis) {
        runRegularly("cleaner", intervalMillis, (key, log) -> deleteOldMessages(key, log, ofBroker));
    }

    private void deleteOldMessages(Key key, PartitionLog log, Retention ofBroker) {
        Topic topic = topics.find(key.topic);
        if (topic == null) {
            return; // it is being deleted
        }
        Retention retention = topic.settings().retention(ofBroker);
        try {
            if (topic.settings().isCompacted()) {
                log.compact(System.currentTimeMillis(), MAX_COMPACTION_KEYS);
            } else if (!retention.equals(Retention.FOREVER)) {
                log.deleteOldMessages(retention, System.currentTimeMillis());
            }
        } catch (ClosedChannelException e) {
            LOG.log(Level.DEBUG, "Closed while deleting old messages");
        } catch (IOException e) {
            LOG.log(Level.ERROR, "Cannot delete old messages of {0}-{1}: {2}", key.topic,
                    String.valueOf(key.partition), e.getMessage());
        }
    }

    private void runRegularly(String name, long intervalMillis, BiConsumer<Key, PartitionLog> task) {
        // One partition with a problem must not keep the others waiting.
        Background.repeat(name, intervalMillis, this::isClosed, () -> open.forEach((key, log) ->
                Background.survive(name + " of " + key.topic + "-" + key.partition, () -> task.accept(key, log))));
    }

    private boolean isClosed() {
        openLock.lock();
        try {
            return closed;
        } finally {
            openLock.unlock();
        }
    }

    private static void flush(Key key, PartitionLog log) {
        try {
            log.flush();
        } catch (ClosedChannelException e) {
            LOG.log(Level.DEBUG, "Closed while flushing");
        } catch (IOException e) {
            LOG.log(Level.ERROR, "Cannot flush {0}-{1}: {2}", key.topic, String.valueOf(key.partition), e.getMessage());
        }
    }

    /**
     * @return the log, or null if there is no such topic or partition
     * @throws IOException if the log exists but cannot be used
     */
    public PartitionLog find(String topicName, int partition) throws IOException {
        Key key = new Key(topicName, partition);
        if (!exists(key)) {
            return null;
        }
        PartitionLog log = open.get(key);
        return log != null ? log : openLog(key);
    }

    public interface Visitor {
        void visit(String topic, int partition, PartitionLog log);
    }

    /** Visits the logs that are in use already. Others are empty or unavailable. */
    public void forEachOpen(Visitor visitor) {
        open.forEach((key, log) -> visitor.visit(key.topic, key.partition, log));
    }

    /** The directory that has all of them. */
    public Path directory() {
        return dataDir;
    }

    /** Returns the size of a log, 0 if nothing was written to it yet, or -1 if it cannot be used. */
    public long sizeInBytes(String topicName, int partition) {
        Key key = new Key(topicName, partition);
        PartitionLog log = open.get(key);
        if (log != null) {
            return log.sizeInBytes();
        }
        openLock.lock();
        try {
            return refused.containsKey(key) ? -1 : 0;
        } finally {
            openLock.unlock();
        }
    }

    /** The number of logs that exist but cannot be used. */
    public int unavailableCount() {
        openLock.lock();
        try {
            return (int) refused.keySet().stream().filter(this::exists).count();
        } finally {
            openLock.unlock();
        }
    }

    private boolean exists(Key key) {
        Topic topic = topics.find(key.topic);
        return topic != null && key.partition >= 0 && key.partition < topic.partitionCount();
    }

    /**
     * Closes and deletes all logs of a topic that is already hidden, see {@link TopicRegistry#startDeletion}.
     * After a failure this can be repeated.
     */
    public void delete(Topic topic) throws IOException {
        openLock.lock();
        try {
            for (int partition = 0; partition < topic.partitionCount(); partition++) {
                Key key = new Key(topic.name(), partition);
                PartitionLog log = open.remove(key);
                refused.remove(key);
                if (log != null) {
                    try {
                        log.close();
                    } catch (IOException e) {
                        LOG.log(Level.WARNING, "Cannot close a deleted log properly", e); // its data is not needed
                    }
                }
                PartitionLog.delete(directory(key));
            }
            Disk.flushDirectory(dataDir);
        } finally {
            openLock.unlock();
        }
    }

    private PartitionLog openLog(Key key) throws IOException {
        openLock.lock();
        try {
            if (closed) {
                throw new IOException("The broker is shutting down");
            }
            if (!exists(key)) {
                return null; // deleted since the caller looked; opening it would create it again
            }
            PartitionLog log = open.get(key);
            if (log != null) {
                return log;
            }
            if (refused.containsKey(key)) {
                throw new IOException(refused.get(key)); // damaged when the broker started
            }
            // It is new, so an error is not about its data. It may be gone next time, like too many open files.
            log = PartitionLog.open(directory(key), settings);
            open.put(key, log);
            return log;
        } finally {
            openLock.unlock();
        }
    }

    /** The last hyphen separates the topic from the partition, so different topics never share a directory. */
    private Path directory(Key key) {
        return dataDir.resolve(key.topic + "-" + key.partition);
    }

    @Override
    public void close() throws IOException {
        openLock.lock();
        try {
            closed = true;
            IOException failure = null;
            for (PartitionLog log : open.values()) {
                try {
                    log.close();
                } catch (IOException e) { // the others still have to be flushed
                    if (failure == null) {
                        failure = e;
                    } else {
                        failure.addSuppressed(e);
                    }
                }
            }
            if (failure != null) {
                throw failure;
            }
        } finally {
            openLock.unlock();
        }
    }
}
