package broker.handler;

import broker.group.TopicPartition;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/** Wakes readers that wait for new messages, but only those that wait for the same partition. */
public final class AppendSignal {
    /** Has no entries for partitions that nobody waits for. */
    private final Map<TopicPartition, Set<Listener>> listeners = new ConcurrentHashMap<>();

    /** Wakes everybody who waits for this partition, because something about it has changed. */
    public void signal(TopicPartition partition) {
        for (Listener listener : listeners.getOrDefault(partition, Set.of())) {
            listener.wake();
        }
    }

    /**
     * Starts to listen. Look for messages again after this, because some may have arrived just before. Then no message
     * is missed.
     */
    public Listener listen(Collection<TopicPartition> partitions) {
        Listener listener = new Listener(List.copyOf(partitions));
        for (TopicPartition partition : listener.partitions) {
            listeners.compute(partition, (key, existing) -> {
                Set<Listener> all = existing == null ? ConcurrentHashMap.newKeySet() : existing;
                all.add(listener);
                return all;
            });
        }
        return listener;
    }

    int partitionCount() {
        return listeners.size();
    }

    /** Belongs to one reader. */
    public final class Listener implements AutoCloseable {
        private final List<TopicPartition> partitions;
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition changed = lock.newCondition();
        private boolean awake; // guarded by lock

        private Listener(List<TopicPartition> partitions) {
            this.partitions = partitions;
        }

        private void wake() {
            lock.lock();
            try {
                awake = true;
                changed.signalAll();
            } finally {
                lock.unlock();
            }
        }

        /** Waits until something has changed since this was called the last time, or until the time is up. */
        public void await(long nanos) throws InterruptedException {
            lock.lock();
            try {
                long left = nanos;
                while (!awake && left > 0) {
                    left = changed.awaitNanos(left);
                }
                awake = false;
            } finally {
                lock.unlock();
            }
        }

        @Override
        public void close() {
            for (TopicPartition partition : partitions) {
                listeners.computeIfPresent(partition, (key, all) -> {
                    all.remove(this);
                    return all.isEmpty() ? null : all;
                });
            }
        }
    }
}
