package broker.log;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(60)
class JournalWriterTest {
    @TempDir
    Path dir;

    private final ReentrantLock lock = new ReentrantLock();
    private final List<String> announced = new ArrayList<>(); // guarded by lock
    private final Set<Thread> announcers = new HashSet<>(); // guarded by lock
    private Journal journal;
    private JournalWriter writer;

    @BeforeEach
    void open() throws IOException {
        journal = open(1_000_000);
        writer = new JournalWriter(journal, lock, List::of);
    }

    @Test
    void oneThreadStoresTheEntriesOfAllThatWait() throws Exception {
        List<Future<Void>> results = addWhileLocked(() -> { });
        for (Future<Void> result : results) {
            result.get();
        }
        assertEquals(1, announcers.size());
        journal.close();
        assertEquals(20, announced.size());
        assertEquals(announced, stored());
    }

    @Test
    void everyThreadHearsAboutAFailure() throws Exception {
        List<Future<Void>> results = addWhileLocked(() -> journal.close());
        for (Future<Void> result : results) {
            Throwable error = assertThrows(ExecutionException.class, result::get).getCause();
            assertEquals(IOException.class, error.getClass());
        }
        assertEquals(List.of(), announced);
        assertEquals(List.of(), stored());
    }

    @Test
    void aFailedAnnouncementDoesNotAffectOthers() throws Exception {
        lock.lock();
        try (ExecutorService threads = Executors.newCachedThreadPool()) {
            Future<Void> bad;
            Future<Void> good;
            try {
                bad = threads.submit(() -> {
                    writer.add(bytes("bad"), () -> {
                        throw new IllegalStateException("test");
                    });
                    return null;
                });
                waitForQueued(1);
                good = threads.submit(add("good"));
                waitForQueued(2);
            } finally {
                lock.unlock();
            }
            assertThrows(ExecutionException.class, bad::get);
            good.get();
        }
        assertEquals(List.of("good"), announced);
    }

    @Test
    void entriesFromManyThreadsSurviveReplacingTheFile() throws Exception {
        journal.close();
        journal = open(500); // so it is replaced often
        writer = new JournalWriter(journal, lock, () -> announced.stream().map(JournalWriterTest::bytes).toList());
        try (ExecutorService threads = Executors.newCachedThreadPool()) {
            List<Future<Void>> results = new ArrayList<>();
            for (int thread = 0; thread < 16; thread++) {
                int id = thread;
                results.add(threads.submit(() -> {
                    for (int i = 0; i < 100; i++) {
                        String entry = id + "-" + i;
                        add(entry).call();
                        lock.lock();
                        try {
                            assertTrue(announced.contains(entry));
                        } finally {
                            lock.unlock();
                        }
                    }
                    return null;
                }));
            }
            for (Future<Void> result : results) {
                result.get();
            }
        }
        journal.close();
        assertEquals(1600, new HashSet<>(announced).size());
        assertEquals(announced, stored());
    }

    /** Starts 20 threads that add entries, and lets them continue when all are waiting. */
    private List<Future<Void>> addWhileLocked(AutoCloseable before) throws Exception {
        List<Future<Void>> results = new ArrayList<>();
        lock.lock();
        try (ExecutorService threads = Executors.newCachedThreadPool()) {
            try {
                for (int i = 0; i < 20; i++) {
                    results.add(threads.submit(add("entry " + i)));
                }
                waitForQueued(20);
                before.close();
            } finally {
                lock.unlock();
            }
        }
        return results;
    }

    private void waitForQueued(int threads) throws InterruptedException {
        while (lock.getQueueLength() < threads) {
            TimeUnit.MILLISECONDS.sleep(1);
        }
    }

    private Callable<Void> add(String entry) {
        return () -> {
            writer.add(bytes(entry), () -> {
                announced.add(entry);
                announcers.add(Thread.currentThread());
            });
            return null;
        };
    }

    private Journal open(long compactAfterBytes) throws IOException {
        Journal opened = new Journal(dir.resolve("test.journal"), compactAfterBytes);
        opened.replace(List.of());
        return opened;
    }

    private List<String> stored() throws IOException {
        List<String> entries = new ArrayList<>();
        new Journal(dir.resolve("test.journal"), 0).read(entry -> entries.add(new String(entry, StandardCharsets.UTF_8)));
        return entries;
    }

    private static byte[] bytes(String entry) {
        return entry.getBytes(StandardCharsets.UTF_8);
    }
}
