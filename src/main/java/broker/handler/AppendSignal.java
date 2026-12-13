package broker.handler;

import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/** Wakes readers that wait for new messages. One signal covers all partitions, so readers check again after it. */
public final class AppendSignal {
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition appended = lock.newCondition();
    private long count;

    /** Take this before checking for messages. Then an append during the check is not missed. */
    public long current() {
        lock.lock();
        try {
            return count;
        } finally {
            lock.unlock();
        }
    }

    public void signal() {
        lock.lock();
        try {
            count++;
            appended.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /** Waits until something was appended after {@code seen} was taken, or until the time is up. */
    public void await(long seen, long nanos) throws InterruptedException {
        lock.lock();
        try {
            while (count == seen && nanos > 0) {
                nanos = appended.awaitNanos(nanos);
            }
        } finally {
            lock.unlock();
        }
    }
}
