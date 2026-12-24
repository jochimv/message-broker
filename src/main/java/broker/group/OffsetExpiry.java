package broker.group;

import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.concurrent.TimeUnit;

/**
 * Forgets the committed offsets of groups that are not used any more. A group is in use while it has members or
 * commits offsets. The time of the last use is not stored, so it is the start of the broker at the earliest.
 */
public final class OffsetExpiry {
    private static final Logger LOG = System.getLogger(OffsetExpiry.class.getName());
    private static final long MAX_CHECK_MILLIS = 60_000;

    private final GroupCoordinator groups;
    private final OffsetStore offsets;
    private final long maxAgeMillis;

    public OffsetExpiry(GroupCoordinator groups, OffsetStore offsets, long maxAgeMillis) {
        this.groups = groups;
        this.offsets = offsets;
        this.maxAgeMillis = maxAgeMillis;
    }

    /** Works in the background until the offsets are closed. */
    public void start() {
        Thread.ofPlatform().daemon().name("offset-expiry").start(() -> {
            try {
                while (!offsets.isClosed()) {
                    Thread.sleep(Math.clamp(maxAgeMillis / 10, 1, MAX_CHECK_MILLIS));
                    check(System.nanoTime());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
    }

    void check(long nowNanos) {
        long maxAgeNanos = TimeUnit.MILLISECONDS.toNanos(maxAgeMillis);
        for (String id : offsets.groupIds()) {
            Group group = groups.find(id);
            if (group != null && !group.isUnused()) {
                offsets.markUsed(id, nowNanos);
            } else if (offsets.isUnusedFor(id, maxAgeNanos, nowNanos)) {
                forget(id, maxAgeNanos, nowNanos);
            }
        }
    }

    private void forget(String id, long maxAgeNanos, long nowNanos) {
        try {
            groups.use(id, group -> group.ifEmpty(() -> {
                if (offsets.isUnusedFor(id, maxAgeNanos, nowNanos)) { // still, now that nobody can commit
                    offsets.deleteGroup(id);
                    LOG.log(Level.INFO, "Forgot the offsets of group {0}, which was not used for a long time", id);
                }
            }));
        } catch (IOException e) {
            if (!offsets.isClosed()) {
                LOG.log(Level.ERROR, "Cannot forget the offsets of group " + id, e);
            }
        }
    }
}
