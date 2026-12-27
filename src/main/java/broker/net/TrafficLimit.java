package broker.net;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Slows down clients that send or read too much, so that they leave something for the others. All connections of the
 * same user, or of the same address without logins, count together.
 *
 * <p>For each client this remembers when its traffic would be finished at the allowed speed. If that is in the future,
 * the client has to wait.
 */
final class TrafficLimit {
    static final long NONE = Long.MAX_VALUE;
    /** Clients can be faster than allowed for a moment, if they were slower before. */
    private static final long BURST_NANOS = TimeUnit.SECONDS.toNanos(1);
    /** Clients usually give up after 30 seconds and send the same again, which would only make it worse. */
    static final long MAX_DELAY_NANOS = TimeUnit.SECONDS.toNanos(20);
    private static final int CLEANUP_SIZE = 1000;

    private final long bytesPerSecond;
    private final Map<Object, Long> busyUntil = new ConcurrentHashMap<>();

    /** @param bytesPerSecond for each client, or {@link #NONE} */
    TrafficLimit(long bytesPerSecond) {
        this.bytesPerSecond = bytesPerSecond;
    }

    /**
     * Counts the traffic and returns for how many nanoseconds the client has to wait.
     *
     * @param now from System.nanoTime()
     */
    long delay(Object client, long bytes, long now) {
        if (bytesPerSecond == NONE || bytes == 0) {
            return 0;
        }
        if (busyUntil.size() >= CLEANUP_SIZE) {
            busyUntil.values().removeIf(until -> until - now <= -BURST_NANOS); // the same as unknown clients
        }
        long nanos = (long) Math.min(bytes * 1e9 / bytesPerSecond, 2.0 * MAX_DELAY_NANOS);
        long until = busyUntil.compute(client, (key, before) -> {
            long start = before == null ? -BURST_NANOS : Math.max(before - now, -BURST_NANOS);
            // Without this limit, a client with many connections could shut itself out for hours.
            return now + Math.min(start + nanos, MAX_DELAY_NANOS);
        });
        return Math.clamp(until - now, 0, MAX_DELAY_NANOS);
    }

    int knownClients() {
        return busyUntil.size();
    }
}
