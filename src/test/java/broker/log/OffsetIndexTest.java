package broker.log;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class OffsetIndexTest {

    @Test
    void emptyIndexPointsToTheStart() {
        assertEquals(0, new OffsetIndex().floorPosition(12345));
    }

    @Test
    void findsTheClosestEntryBeforeAnOffset() {
        OffsetIndex index = new OffsetIndex();
        for (int i = 0; i < 1000; i++) {
            index.add(100 + 10 * i, 4096L * i, 0);
        }
        assertEquals(0, index.floorPosition(100));
        assertEquals(0, index.floorPosition(109));
        assertEquals(4096, index.floorPosition(110));
        assertEquals(4096, index.floorPosition(119));
        assertEquals(4096L * 999, index.floorPosition(1_000_000));
    }

    @Test
    void batchesCloseToTheLastEntryAreLeftOut() {
        OffsetIndex index = new OffsetIndex();
        index.add(1, 4095, 0);
        index.add(2, 4096, 0);
        index.add(3, 8191, 0);
        index.add(4, 8192, 0);
        assertEquals(0, index.floorPosition(1));
        assertEquals(4096, index.floorPosition(3));
        assertEquals(8192, index.floorPosition(4));
    }
}
