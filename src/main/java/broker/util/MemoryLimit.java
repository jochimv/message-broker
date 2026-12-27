package broker.util;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Counts about how much memory something uses that clients can add to. Without a limit, a single client could use up
 * all memory. If the data is stored too, the broker could not even start again.
 */
public final class MemoryLimit {
    private static final Logger LOG = System.getLogger(MemoryLimit.class.getName());
    private static final long NANOS_BETWEEN_WARNINGS = TimeUnit.SECONDS.toNanos(30);

    private final String name;
    private final long maxBytes;
    private final AtomicLong used = new AtomicLong();
    private final AtomicLong lastWarning = new AtomicLong(System.nanoTime() - NANOS_BETWEEN_WARNINGS);
    private volatile boolean wasFull;

    /** @param name of the things that use the memory, for warnings */
    public MemoryLimit(String name, long maxBytes) {
        this.name = name;
        this.maxBytes = maxBytes;
    }

    /** @param part the limit is Java's memory divided by this */
    public static MemoryLimit partOfAll(String name, int part) {
        return new MemoryLimit(name, Runtime.getRuntime().maxMemory() / part);
    }

    public static MemoryLimit none() {
        return new MemoryLimit("", Long.MAX_VALUE);
    }

    /** Whether there is room for anybody, new or not. Unlike {@link #hasRoom}, a refusal has no consequences. */
    public boolean hasPlentyOfRoom(long bytes) {
        return used.get() + bytes <= maxBytes / 2;
    }

    /**
     * New things can only take half of the memory. So the ones that are already there can go on working.
     *
     * @param bytes how much more is needed; there is always room for nothing
     */
    public boolean hasRoom(long bytes, boolean forNew) {
        if (bytes <= 0 || used.get() + bytes <= (forNew ? maxBytes / 2 : maxBytes)) {
            return true;
        }
        wasFull = true;
        long now = System.nanoTime();
        long last = lastWarning.get();
        if (now - last >= NANOS_BETWEEN_WARNINGS && lastWarning.compareAndSet(last, now)) {
            LOG.log(Level.WARNING, "The {0} use {1} bytes of memory. There is no room for more", name, used.get());
        }
        return false;
    }

    /** Counts memory that is used from now on, or that is free again if the number is negative. */
    public void change(long bytes) {
        used.addAndGet(bytes);
    }

    public long used() {
        return used.get();
    }

    public boolean wasFull() {
        return wasFull;
    }

    /** Whether somebody found no room since the last call of this. */
    public boolean takeWasFull() {
        boolean result = wasFull;
        wasFull = false;
        return result;
    }
}
