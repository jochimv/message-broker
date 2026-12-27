package broker.group;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Counts about how much memory all consumer groups use together. Members stay for up to half an hour after their
 * client is gone, so without a limit a single client could use up all memory with members that it invents.
 */
final class GroupMemory {
    static final GroupMemory UNLIMITED = new GroupMemory(Long.MAX_VALUE);

    private final long maxBytes;
    private final AtomicLong used = new AtomicLong();
    private volatile boolean wasFull;

    GroupMemory(long maxBytes) {
        this.maxBytes = maxBytes;
    }

    /**
     * New members can only take half of the memory. So the ones that are already there can go on working.
     *
     * @param bytes how much more is needed
     */
    boolean hasRoom(long bytes, boolean forNewMember) {
        boolean hasRoom = used.get() + bytes <= (forNewMember ? maxBytes / 2 : maxBytes);
        if (!hasRoom) {
            wasFull = true;
        }
        return hasRoom;
    }

    void change(long bytes) {
        used.addAndGet(bytes);
    }

    long used() {
        return used.get();
    }

    boolean wasFull() {
        return wasFull;
    }

    /** Whether somebody found no room since the last call of this. */
    boolean takeWasFull() {
        boolean result = wasFull;
        wasFull = false;
        return result;
    }
}
