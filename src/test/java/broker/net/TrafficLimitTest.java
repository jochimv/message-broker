package broker.net;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class TrafficLimitTest {
    private static final long SECOND = 1_000_000_000;
    /** The clock can have any value, also one that is about to overflow. */
    private static final long START = Long.MAX_VALUE - 5 * SECOND;

    private final TrafficLimit limit = new TrafficLimit(1000);

    @Test
    void fastClientsWaitAndOthersDoNot() {
        assertEquals(0, limit.delay("a", 1000, START)); // one second at once is fine
        assertEquals(SECOND / 2, limit.delay("a", 500, START));
        assertEquals(0, limit.delay("b", 10, START));
        assertEquals(SECOND / 2, limit.delay("a", 1000, START + SECOND));
        assertEquals(0, limit.delay("a", 1000, START + 100 * SECOND));
        assertEquals(SECOND, limit.delay("a", 1000, START + 100 * SECOND)); // a long pause does not save up more
        assertEquals(0, limit.delay("a", 0, START + 100 * SECOND));
    }

    @Test
    void theAverageIsTheLimit() {
        long now = START;
        long bytes = 0;
        for (int i = 0; i < 10_000; i++) {
            int size = 1 + i * 7919 % 3000;
            bytes += size;
            now += limit.delay("a", size, now);
        }
        double perSecond = bytes * 1e9 / (now - START);
        assertTrue(perSecond > 999 && perSecond < 1001, perSecond + " bytes per second");
    }

    @Test
    void nobodyWaitsForTooLong() {
        for (int i = 0; i < 10; i++) {
            assertTrue(limit.delay("a", Integer.MAX_VALUE, START) <= TrafficLimit.MAX_DELAY_NANOS);
        }
        assertEquals(0, limit.delay("a", 1000, START + TrafficLimit.MAX_DELAY_NANOS + SECOND));
    }

    @Test
    void formerClientsAreForgotten() {
        for (int i = 0; i < 100_000; i++) {
            limit.delay(i, 10, START + i * SECOND / 100);
        }
        assertTrue(limit.knownClients() <= 1000, limit.knownClients() + " clients");
        assertEquals(0, new TrafficLimit(TrafficLimit.NONE).delay("a", Long.MAX_VALUE, START));
    }
}
