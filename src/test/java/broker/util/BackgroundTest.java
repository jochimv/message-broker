package broker.util;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class BackgroundTest {

    @Test
    void goesOnAfterErrorsUntilItIsClosed() throws InterruptedException {
        CountDownLatch threeTimes = new CountDownLatch(3);
        AtomicBoolean closed = new AtomicBoolean();
        AtomicInteger runsAfterClosing = new AtomicInteger();
        Background.repeat("test", 1, closed::get, () -> {
            if (closed.get()) {
                runsAfterClosing.incrementAndGet();
            }
            threeTimes.countDown();
            if (threeTimes.getCount() == 2) {
                throw new IllegalStateException("test");
            }
            throw new OutOfMemoryError("test");
        });
        assertTrue(threeTimes.await(20, TimeUnit.SECONDS));
        closed.set(true);
        Thread.sleep(100);
        assertFalse(runsAfterClosing.get() > 1); // one can be on its way
    }
}
