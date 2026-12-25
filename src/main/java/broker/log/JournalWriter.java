package broker.log;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Lets many threads add entries to a journal. One of them writes the entries of all that are waiting, so they need
 * only one flush together.
 */
public final class JournalWriter {
    private final Journal journal;
    private final ReentrantLock lock;
    private final Journal.CurrentEntries current;
    private final Queue<Waiting> queue = new ConcurrentLinkedQueue<>();

    private static final class Waiting {
        private final byte[] content;
        private final Runnable whenStored;
        private boolean finished; // guarded by lock, like the other field
        private Throwable error;

        private Waiting(byte[] content, Runnable whenStored) {
            this.content = content;
            this.whenStored = whenStored;
        }
    }

    /**
     * @param lock held whenever the journal is used, also by the caller
     * @param current called with the lock
     */
    public JournalWriter(Journal journal, ReentrantLock lock, Journal.CurrentEntries current) {
        this.journal = journal;
        this.lock = lock;
        this.current = current;
    }

    /**
     * Adds an entry and returns after it is on disk.
     *
     * @param whenStored runs with the lock, possibly in another thread, once the entry is on disk. It must not fail.
     *         Entries are stored and announced in the same order
     */
    public void add(byte[] content, Runnable whenStored) throws IOException {
        Waiting own = new Waiting(content, whenStored);
        queue.add(own);
        lock.lock();
        try {
            if (!own.finished) {
                writeAllWaiting();
            }
            if (own.error != null) {
                // Every thread gets its own exception, because a shared one would show the wrong stack trace.
                throw new IOException(own.error.getMessage(), own.error);
            }
            journal.compactIfNeeded(current);
        } finally {
            lock.unlock();
        }
    }

    private void writeAllWaiting() {
        List<Waiting> all = new ArrayList<>();
        for (Waiting next = queue.poll(); next != null; next = queue.poll()) {
            all.add(next);
        }
        Throwable error = null;
        try {
            journal.addAll(all.stream().map(waiting -> waiting.content).toList());
        } catch (Throwable e) { // the other threads must hear about every kind of failure
            error = e;
        }
        for (Waiting waiting : all) {
            waiting.finished = true;
            waiting.error = error;
            if (error == null) {
                try {
                    waiting.whenStored.run();
                } catch (Throwable e) { // only this thread is affected
                    waiting.error = e;
                }
            }
        }
    }
}
