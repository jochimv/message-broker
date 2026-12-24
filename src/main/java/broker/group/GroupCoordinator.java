package broker.group;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * All consumer groups. Memberships only live in memory: after a restart the members notice that they are unknown
 * and join again. Their committed offsets are in the {@link OffsetStore}.
 *
 * <p>Groups without members are forgotten whenever there are twice as many groups as after the last time.
 */
public final class GroupCoordinator {
    private static final int FIRST_CLEANUP = 1000;

    private static final class Entry {
        private final Group group = new Group();
        /** How many threads need the group to stay. Only changed inside operations of the map, which are atomic. */
        private int uses;
    }

    public interface Use<T, E extends Exception> {
        T apply(Group group) throws E;
    }

    private final Map<String, Entry> groups = new ConcurrentHashMap<>();
    private final int firstCleanup;
    private final ReentrantLock cleanupLock = new ReentrantLock();
    private volatile int nextCleanup;

    public GroupCoordinator() {
        this(FIRST_CLEANUP);
    }

    GroupCoordinator(int firstCleanup) {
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
            Entry used = existing == null ? new Entry() : existing;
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
        if (groups.size() < nextCleanup || !cleanupLock.tryLock()) {
            return;
        }
        try {
            for (String id : groups.keySet()) {
                groups.computeIfPresent(id, (key, entry) -> entry.uses == 0 && entry.group.isUnused() ? null : entry);
            }
            nextCleanup = Math.max(firstCleanup, 2 * groups.size());
        } finally {
            cleanupLock.unlock();
        }
    }
}
