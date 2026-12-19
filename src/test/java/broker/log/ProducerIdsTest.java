package broker.log;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ProducerIdsTest {
    @TempDir
    Path dir;

    @Test
    void idsAreNeverUsedTwiceEvenAfterRestarts() throws IOException {
        Set<Long> used = new HashSet<>();
        for (int count : new int[] {1, 0, ProducerIds.BLOCK_SIZE, ProducerIds.BLOCK_SIZE + 1, 5}) {
            ProducerIds ids = ProducerIds.open(dir);
            for (int i = 0; i < count; i++) {
                long id = ids.next();
                assertTrue(id >= 0 && used.add(id), "ID " + id);
            }
        }
    }

    @Test
    void damagedFileIsRefused() throws IOException {
        ProducerIds.open(dir).next();
        Files.writeString(dir.resolve("producer-ids.meta"), "next 0\n");
        assertThrows(IOException.class, () -> ProducerIds.open(dir));
    }

    @Test
    void failedReservationGivesNoId() throws IOException {
        ProducerIds ids = ProducerIds.open(dir);
        Path obstacle = Files.createDirectory(dir.resolve("producer-ids.meta.tmp"));
        assertThrows(IOException.class, ids::next);
        Files.delete(obstacle);
        assertEquals(0, ids.next());
    }
}
