package broker.log;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Killing the process does not test flushing, because the operating system still has the data. This does. */
class PowerLossTest {
    private static final long MAX_SEGMENT_BYTES = 700;

    @TempDir
    Path dir;

    @Test
    void confirmedMessagesSurviveAPowerLoss() throws Exception {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        List<byte[]> confirmed = new ArrayList<>();
        long end = 0;
        for (int round = 0; round < 100; round++) {
            String context = "seed " + seed + ", round " + round;
            PowerLossDisk disk = new PowerLossDisk();
            try (PartitionLog log = PartitionLog.open(dir, MAX_SEGMENT_BYTES, disk)) {
                assertStored(confirmed, log, context);
                for (int i = random.nextInt(10); i > 0; i--) {
                    int count = 1 + random.nextInt(5);
                    byte[] batch = TestBatches.batch(count, new byte[random.nextInt(200)]);
                    log.append(batch.clone());
                    confirmed.add(TestBatches.stored(batch, end));
                    end += count;
                }
            }
            disk.losePower(random);
        }
    }

    private static void assertStored(List<byte[]> confirmed, PartitionLog log, String context) throws Exception {
        byte[] expected = TestBatches.join(confirmed.toArray(new byte[0][]));
        byte[] actual = log.read(0, Integer.MAX_VALUE, true);
        assertTrue(actual.length >= expected.length, context);
        assertArrayEquals(expected, Arrays.copyOf(actual, expected.length), context);
    }
}
