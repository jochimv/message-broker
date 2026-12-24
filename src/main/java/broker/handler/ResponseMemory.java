package broker.handler;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Limits how much memory the messages in all responses together use.
 *
 * <p>Nobody ever waits for this memory. When it runs short, clients get fewer messages at once. So a client that
 * does not read its response can make others slower, but cannot stop them.
 */
public final class ResponseMemory {
    /** Can fall below zero, see {@link Share#take}. */
    private final AtomicLong free;

    public ResponseMemory(long bytes) {
        this.free = new AtomicLong(bytes);
    }

    public Share newShare() {
        return new Share();
    }

    /** What one connection uses. Not safe for several threads. */
    public final class Share implements AutoCloseable {
        private long held;

        private Share() {
        }

        /** Takes as much as is free, but at most {@code wanted}. */
        int takeUpTo(int wanted) {
            long before = free.getAndUpdate(bytes -> bytes - Math.clamp(bytes, 0, wanted));
            int taken = Math.clamp(before, 0, wanted);
            held += taken;
            return taken;
        }

        /** Takes the memory even if it is not free. A client has to get at least one batch, or it is stuck. */
        void take(int bytes) {
            free.addAndGet(-bytes);
            held += bytes;
        }

        void giveBack(int bytes) {
            free.addAndGet(bytes);
            held -= bytes;
        }

        /** Gives everything back. The share can be used again. */
        @Override
        public void close() {
            free.addAndGet(held);
            held = 0;
        }
    }
}
