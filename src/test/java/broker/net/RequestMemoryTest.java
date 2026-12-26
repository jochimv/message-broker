package broker.net;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import broker.net.RequestMemory.Reservation;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class RequestMemoryTest {
    private static final int MB = 1024 * 1024;

    private final RequestMemory memory = new RequestMemory(10 * MB);

    @Test
    void largeRequestsWaitForEachOther() throws Exception {
        Reservation first = memory.reserve(3 * MB, true, 0);
        Reservation second = memory.reserve(2 * MB, true, 0);
        assertNotNull(first);
        assertNotNull(second);
        assertNull(memory.reserve(MB, true, 50));

        CompletableFuture<Reservation> waiting = CompletableFuture.supplyAsync(() -> reserve(MB));
        Thread.sleep(100);
        assertFalse(waiting.isDone());
        second.close();
        assertNotNull(waiting.get(20, TimeUnit.SECONDS));
    }

    @Test
    void smallRequestsNeverWait() throws Exception {
        assertNotNull(memory.reserve(5 * MB, true, 0));
        for (int i = 0; i < 10_000; i++) {
            assertNotNull(memory.reserve(64 * 1024, true, 0));
        }
    }

    @Test
    void aRequestLargerThanTheMemoryGetsAllOfIt() throws Exception {
        try (Reservation all = memory.reserve(Integer.MAX_VALUE, true, 0)) {
            assertNotNull(all);
            assertNull(memory.reserve(MB, true, 0));
        }
        assertNotNull(memory.reserve(5 * MB, true, 0));
    }

    @Test
    void requestsWithoutMessagesNeedMoreMemory() throws Exception {
        assertNotNull(memory.reserve(300 * 1024, false, 0)); // 9 of 10 MB
        assertNull(memory.reserve(MB, true, 0));
    }

    @Test
    void requestsWithoutMessagesAreLimited() {
        assertEquals(MB, memory.maxBytesWithoutMessages()); // the minimum
        assertEquals(100 * MB, new RequestMemory(3000L * MB).maxBytesWithoutMessages());
    }

    private Reservation reserve(int bytes) {
        try {
            return memory.reserve(bytes, true, 30_000);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }
}
