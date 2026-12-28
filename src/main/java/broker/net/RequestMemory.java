package broker.net;

import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * Limits how much memory large requests together use. Small ones do not count, so they never have to wait.
 *
 * <p>Some requests are answered much later, for example when there are new messages. All of these together can only
 * have half of the memory. Otherwise nobody could send large messages meanwhile.
 */
final class RequestMemory {
    private static final int SMALL_REQUEST_BYTES = 64 * 1024;
    /** The messages are copied out of the request. */
    private static final int MEMORY_PER_MESSAGE_BYTE = 2;
    /** Other requests consist of many small parts. A name of one letter takes 3 bytes there, but about 60 in Java. */
    private static final int MEMORY_PER_OTHER_BYTE = 30;
    /** The request, a copy of the data, and some room for the rest. */
    private static final int MEMORY_PER_DATA_BYTE = 3;
    /** Always allowed, so that large groups work even with little memory. */
    private static final int MIN_BYTES_WITHOUT_MESSAGES = 1024 * 1024;
    private static final int UNIT_BYTES = 1024;

    private final int units;
    /** Fair, so that a very large request gets its turn between smaller ones. */
    private final Semaphore free;
    /** The part of the memory that requests can keep while they wait. */
    private final Semaphore freeForWaiting;

    RequestMemory(long bytes) {
        this.units = Math.clamp(bytes / UNIT_BYTES, 1, Integer.MAX_VALUE);
        this.free = new Semaphore(units, true);
        this.freeForWaiting = new Semaphore(units / 2);
    }

    static boolean isLarge(int requestBytes) {
        return requestBytes > SMALL_REQUEST_BYTES;
    }

    /** Only requests with messages have a good reason to be larger than this. */
    int maxBytesWithoutMessages() {
        return Math.clamp((long) units * UNIT_BYTES / MEMORY_PER_OTHER_BYTE, MIN_BYTES_WITHOUT_MESSAGES,
                Integer.MAX_VALUE);
    }

    /**
     * Waits until there is memory for a request. One that needs more than there is in total gets all of it.
     *
     * @return to be closed when the request is not needed any more, or null if the time is up
     */
    Reservation reserve(int requestBytes, boolean hasMessages, long maxWaitMillis) throws InterruptedException {
        int perByte = hasMessages ? MEMORY_PER_MESSAGE_BYTE : MEMORY_PER_OTHER_BYTE;
        int needed = isLarge(requestBytes)
                ? (int) Math.min(units, (long) requestBytes * perByte / UNIT_BYTES)
                : 0;
        return free.tryAcquire(needed, maxWaitMillis, TimeUnit.MILLISECONDS) ? new Reservation(requestBytes, needed)
                : null;
    }

    /** Only for the thread that handles the request. */
    final class Reservation implements AutoCloseable {
        private final int requestBytes;
        private int held;
        private int heldForWaiting;

        private Reservation(int requestBytes, int held) {
            this.requestBytes = requestBytes;
            this.held = held;
        }

        /** Whether this request may keep its memory for a long time. */
        boolean mayWait() {
            return mayWait(held);
        }

        /** The same for a request that mostly consists of data without small parts, which needs less memory. */
        boolean mayWaitWithData() {
            return mayWait((int) Math.min(held, (long) requestBytes * MEMORY_PER_DATA_BYTE / UNIT_BYTES));
        }

        private boolean mayWait(int needed) {
            if (heldForWaiting == 0) {
                if (!freeForWaiting.tryAcquire(needed)) {
                    return false;
                }
                heldForWaiting = needed;
                free.release(held - needed);
                held = needed;
            }
            return true;
        }

        @Override
        public void close() {
            freeForWaiting.release(heldForWaiting);
            free.release(held);
            heldForWaiting = 0;
            held = 0;
        }
    }
}
