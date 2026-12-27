package broker.group;

import java.lang.System.Logger.Level;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * All consumer groups. Memberships only live in memory: after a restart the members notice that they are unknown
 * and join again. Their committed offsets are in the {@link OffsetStore}.
 *
 * <p>Groups without members are forgotten whenever there are twice as many groups as after the last time, or when they
 * use too much memory.
 */
public final class GroupCoordinator {
    private static final int FIRST_CLEANUP = 1000;

    private static final long MIN_NANOS_BETWEEN_CLEANUPS = TimeUnit.SECONDS.toNanos(1);
    private static final System.Logger LOG = System.getLogger(GroupCoordinator.class.getName());

    private static final class Entry {
        private final Group group;
        /** How many threads need the group to stay. Only changed inside operations of the map, which are atomic. */
        private int uses;

        Entry(Group group) {
            this.group = group;
        }
    }

    public interface Use<T, E extends Exception> {
        T apply(Group group) throws E;
    }

    private final Map<String, Entry> groups = new ConcurrentHashMap<>();
    private final GroupMemory memory;
    private final int firstCleanup;
    private final ReentrantLock cleanupLock = new ReentrantLock();
    private volatile int nextCleanup;
    private long lastCleanupNanos = System.nanoTime() - MIN_NANOS_BETWEEN_CLEANUPS; // guarded by cleanupLock

    public GroupCoordinator() {
        this(FIRST_CLEANUP, new GroupMemory(Runtime.getRuntime().maxMemory() / 8));
    }

    GroupCoordinator(int firstCleanup, GroupMemory memory) {
        this.memory = memory;
        this.firstCleanup = firstCleanup;
        this.nextCleanup = firstCleanup;
    }

    /** Returns the group, or null if it has no members. It can also be a group that has just lost all of them. */
    public Group find(String groupId) {
        Entry entry = groups.get(groupId);
        return entry == null ? null : entry.group;
    }

    /** Returns at least all groups that have members. */
    public Set<String> ids() {
        return Set.copyOf(groups.keySet());
    }

    /** Uses a group that may not exist yet. It is not forgotten meanwhile. */
    public <T, E extends Exception> T use(String groupId, Use<T, E> use) throws E {
        Entry entry = groups.compute(groupId, (id, existing) -> {
            Entry used = existing == null ? new Entry(new Group(groupId, memory)) : existing;
            used.uses++;
            return used;
        });
        try {
            return use.apply(entry.group);
        } finally {
            groups.computeIfPresent(groupId, (id, used) -> {
                used.uses--;
                return used;
            });
            forgetUnusedIfMany();
        }
    }

    private void forgetUnusedIfMany() {
        boolean isMany = groups.size() >= nextCleanup;
        if (!isMany && !memory.wasFull() || !cleanupLock.tryLock()) {
            return;
        }
        try {
            long now = System.nanoTime();
            if (!isMany && now - lastCleanupNanos < MIN_NANOS_BETWEEN_CLEANUPS) {
                return;
            }
            lastCleanupNanos = now;
            if (memory.takeWasFull()) {
                LOG.log(Level.WARNING, "Consumer groups use {0} bytes. That is too much for more members", memory.used());
            }
            for (String id : groups.keySet()) {
                groups.computeIfPresent(id, (key, entry) -> entry.uses == 0 && entry.group.isUnused() ? null : entry);
            }
            nextCleanup = Math.max(firstCleanup, 2 * groups.size());
        } finally {
            cleanupLock.unlock();
        }
    }
}
