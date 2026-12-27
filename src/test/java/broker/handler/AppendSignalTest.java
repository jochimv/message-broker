package broker.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import broker.group.TopicPartition;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class AppendSignalTest {
    private static final TopicPartition ONE = new TopicPartition("t", 1);
    private static final TopicPartition TWO = new TopicPartition("t", 2);
    private static final long SHORT = TimeUnit.MILLISECONDS.toNanos(50);
    private static final long LONG = TimeUnit.SECONDS.toNanos(50);

    private final AppendSignal signal = new AppendSignal();

    @Test
    void onlyReadersOfThePartitionAreWoken() throws InterruptedException {
        try (AppendSignal.Listener one = signal.listen(List.of(ONE));
                AppendSignal.Listener both = signal.listen(List.of(ONE, TWO))) {
            signal.signal(TWO); // before they wait
            assertTrue(millisOf(both, LONG) < 10_000);
            assertTrue(millisOf(one, SHORT) >= 45);
            assertTrue(millisOf(both, SHORT) >= 45); // every change wakes only once
            signal.signal(ONE);
            assertTrue(millisOf(one, LONG) < 10_000);
        }
        assertEquals(0, signal.partitionCount());
    }

    private static long millisOf(AppendSignal.Listener listener, long nanos) throws InterruptedException {
        long start = System.nanoTime();
        listener.await(nanos);
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    }

    /** Readers come and go while the number changes. If one missed the last change, it would wait for too long. */
    @Test
    void noChangeIsMissed() throws Exception {
        int last = 20_000;
        AtomicInteger number = new AtomicInteger();
        List<Thread> readers = new ArrayList<>();
        AtomicInteger finished = new AtomicInteger();
        for (int i = 0; i < 8; i++) {
            readers.add(Thread.startVirtualThread(() -> {
                try {
                    for (int seen = 0; seen < last; ) {
                        try (AppendSignal.Listener listener = signal.listen(List.of(ONE, TWO))) {
                            while (number.get() == seen) {
                                listener.await(Long.MAX_VALUE);
                            }
                            seen = number.get();
                        }
                    }
                    finished.incrementAndGet();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));
        }
        for (int i = 0; i < last; i++) {
            number.incrementAndGet();
            signal.signal(i % 2 == 0 ? ONE : TWO);
        }
        for (Thread reader : readers) {
            reader.join(20_000);
        }
        assertEquals(8, finished.get());
        assertEquals(0, signal.partitionCount());
    }
}
