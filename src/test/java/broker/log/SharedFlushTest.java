package broker.log;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Stops one writer in the middle of its flush, and checks what others can do meanwhile. */
class SharedFlushTest {
    private static final LogSettings ONE_PER_FILE = LogSettings.flushAlways(1);

    @TempDir
    Path dir;

    private final PowerLossDisk disk = new PowerLossDisk();
    private final CountDownLatch flushing = new CountDownLatch(1);
    private final CountDownLatch mayContinue = new CountDownLatch(1);
    private final ExecutorService executor = Executors.newCachedThreadPool();

    @AfterEach
    void stop() {
        mayContinue.countDown();
        executor.shutdown();
    }

    @Test
    void nothingIsVisibleOrConfirmedBeforeItIsFlushed() throws Exception {
        byte[] first = TestBatches.numbered(1, 7, 0, 0);
        try (PartitionLog log = open()) {
            Future<Long> writer = appendAndStopInFlush(log, first);
            Future<Long> repeated = executor.submit(() -> log.append(first.clone()));
            Future<Long> second = executor.submit(() -> log.append(TestBatches.numbered(1, 8, 0, 0)));
            Thread.sleep(200);
            assertFalse(writer.isDone() || repeated.isDone() || second.isDone());
            assertEquals(0, log.endOffset());
            assertEquals(0, log.read(0, 1000, true).length);
            assertThrows(OffsetOutOfRangeException.class, () -> log.read(1, 1000, true));

            mayContinue.countDown();
            assertEquals(0, writer.get(20, TimeUnit.SECONDS));
            assertEquals(0, repeated.get(20, TimeUnit.SECONDS));
            assertEquals(1, second.get(20, TimeUnit.SECONDS));
            assertEquals(2, log.endOffset());
        }
    }

    @Test
    void aFullFileIsSafeBeforeTheNextOneExists() throws Exception {
        try (PartitionLog log = open()) {
            Future<Long> first = appendAndStopInFlush(log, batch(1)); // not on disk yet
            Future<Long> second = executor.submit(() -> log.append(batch(2)));
            waitForFile(1);
            Path copy = Files.createDirectory(dir.resolve("copy"));
            disk.copyAfterPowerLoss(new Random(), copy);
            try (PartitionLog survived = PartitionLog.open(copy, ONE_PER_FILE)) { // fails if the first is damaged
                assertTrue(survived.endOffset() >= 1);
            }
            mayContinue.countDown();
            assertEquals(0, first.get(20, TimeUnit.SECONDS));
            assertEquals(1, second.get(20, TimeUnit.SECONDS));
        }
    }

    @Test
    void messagesWrittenDuringAFlushNeedAnotherOne() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir.resolve("log"), LogSettings.flushAlways(1000), disk)) {
            Future<Long> first = appendAndStopInFlush(log, batch(1));
            Future<Long> second = executor.submit(() -> log.append(batch(2)));
            Thread.sleep(100); // it is written now, and waits for the flush
            CompletableFuture<Long> endDuringSecondFlush = new CompletableFuture<>();
            disk.duringNextFlush(() -> endDuringSecondFlush.complete(log.endOffset()));
            mayContinue.countDown();
            assertEquals(0, first.get(20, TimeUnit.SECONDS));
            assertEquals(1, second.get(20, TimeUnit.SECONDS));
            assertEquals(1, endDuringSecondFlush.get(20, TimeUnit.SECONDS));
        }
    }

    @Test
    void aFullFileCanBeCompactedDuringItsFlush() throws Exception {
        try (PartitionLog log = open()) {
            log.append(CompactionTest.keyed("a"));
            Future<Long> second = appendAndStopInFlush(log, CompactionTest.keyed("a"));
            Future<Long> third = executor.submit(() -> log.append(CompactionTest.keyed("a")));
            waitForFile(2);
            Future<Long> fourth = executor.submit(() -> log.append(CompactionTest.keyed("a")));
            waitForFile(3);
            waitForContent(3); // until then, the log may not know yet that the file before is complete
            assertEquals(2, log.compact(0, 1000)); // also replaces the file that is being flushed
            mayContinue.countDown();
            assertEquals(1, second.get(20, TimeUnit.SECONDS));
            assertEquals(2, third.get(20, TimeUnit.SECONDS));
            assertEquals(3, fourth.get(20, TimeUnit.SECONDS));
            assertEquals(4, log.append(batch(1))); // the log still works
        }
    }

    private PartitionLog open() throws IOException {
        return PartitionLog.open(dir.resolve("log"), ONE_PER_FILE, disk);
    }

    private Future<Long> appendAndStopInFlush(PartitionLog log, byte[] batch) throws InterruptedException {
        disk.duringNextFlush(() -> {
            flushing.countDown();
            try {
                mayContinue.await();
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        });
        Future<Long> writer = executor.submit(() -> log.append(batch.clone()));
        flushing.await();
        return writer;
    }

    private void waitForFile(long baseOffset) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (Files.notExists(dir.resolve("log").resolve(Segment.fileName(baseOffset)))) {
            assertTrue(System.nanoTime() < end, "no file for offset " + baseOffset);
            Thread.sleep(5);
        }
    }

    private void waitForContent(long baseOffset) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (Files.size(dir.resolve("log").resolve(Segment.fileName(baseOffset))) == 0) {
            assertTrue(System.nanoTime() < end, "no message with offset " + baseOffset);
            Thread.sleep(5);
        }
    }

    private static byte[] batch(int number) {
        return TestBatches.batch(1, new byte[39], number);
    }
}
