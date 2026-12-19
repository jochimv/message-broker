package broker.group;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * All consumer groups. Memberships only live in memory: after a restart the members notice that they are unknown
 * and join again. Their committed offsets are in the {@link OffsetStore}.
 */
public final class GroupCoordinator {
    private final Map<String, Group> groups = new ConcurrentHashMap<>();

    /** Returns the group, or null if nobody has joined it. */
    public Group find(String groupId) {
        return groups.get(groupId);
    }

    /** Returns the groups that somebody has used since the start, also if they have no members any more. */
    public Set<String> ids() {
        return Set.copyOf(groups.keySet());
    }

    public Group findOrCreate(String groupId) {
        return groups.computeIfAbsent(groupId, id -> new Group());
    }
}
