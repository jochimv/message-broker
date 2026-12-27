package broker.group;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import broker.util.MemoryLimit;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class OffsetStoreTest {
    private static final TopicPartition A0 = new TopicPartition("a", 0);
    private static final TopicPartition A1 = new TopicPartition("a", 1);

    @TempDir
    Path dir;

    @Test
    void offsetsSurviveReopening() throws IOException {
        try (OffsetStore store = OffsetStore.open(dir)) {
            assertNull(store.find("g", A0));
            store.commit("g", Map.of(A0, new CommittedOffset(5, "note"), A1, new CommittedOffset(6, null)));
            store.commit("g", Map.of(A0, new CommittedOffset(3, ""))); // going back is allowed
            store.commit("\u0159\u0000\uD83D\uDE00", Map.of(A0, new CommittedOffset(1, null)));
        }
        try (OffsetStore store = OffsetStore.open(dir)) {
            assertEquals(new CommittedOffset(3, ""), store.find("g", A0));
            assertEquals(new CommittedOffset(6, null), store.find("g", A1));
            assertEquals(1, store.find("\u0159\u0000\uD83D\uDE00", A0).offset());
            assertEquals(2, store.findAll("g").size());
            assertEquals(Map.of(), store.findAll("other"));
        }
    }

    @Test
    void offsetsOfADeletedTopicAreForgotten() throws IOException {
        TopicPartition other = new TopicPartition("a-1", 0);
        try (OffsetStore store = OffsetStore.open(dir)) {
            store.commit("g", Map.of(A0, new CommittedOffset(5, null), A1, new CommittedOffset(6, null),
                    other, new CommittedOffset(7, null)));
            store.commit("only-a", Map.of(A0, new CommittedOffset(8, null)));
            store.deleteTopic("a");
            store.deleteTopic("a");
            store.commit("h", Map.of(other, new CommittedOffset(9, null)));
        }
        try (OffsetStore store = OffsetStore.open(dir)) {
            assertEquals(Map.of(other, new CommittedOffset(7, null)), store.findAll("g"));
            assertEquals(Map.of(), store.findAll("only-a"));
            assertEquals(9, store.find("h", other).offset());
        }
    }

    @Test
    void journalCutAtAnyPositionKeepsEarlierCommits() throws IOException {
        Path file = dir.resolve("offsets.journal");
        long firstBytes;
        byte[] all;
        try (OffsetStore store = OffsetStore.open(dir)) {
            store.commit("g", Map.of(A0, new CommittedOffset(1, null)));
            firstBytes = Files.size(file);
            store.commit("g", Map.of(A0, new CommittedOffset(2, "x")));
            all = Files.readAllBytes(file);
        }
        for (int length = (int) firstBytes; length <= all.length; length++) {
            Files.write(file, Arrays.copyOf(all, length));
            long expected = length == all.length ? 2 : 1;
            try (OffsetStore store = OffsetStore.open(dir)) {
                assertEquals(expected, store.find("g", A0).offset(), "cut to " + length);
                store.commit("g", Map.of(A1, new CommittedOffset(9, null)));
            }
            try (OffsetStore store = OffsetStore.open(dir)) {
                assertEquals(expected, store.find("g", A0).offset(), "cut to " + length);
                assertEquals(9, store.find("g", A1).offset(), "cut to " + length);
            }
        }
    }

    @Test
    void zerosAtTheEndAreIgnored() throws IOException {
        try (OffsetStore store = OffsetStore.open(dir)) {
            store.commit("g", Map.of(A0, new CommittedOffset(1, null)));
        }
        Files.write(dir.resolve("offsets.journal"), new byte[100], StandardOpenOption.APPEND);
        try (OffsetStore store = OffsetStore.open(dir)) {
            assertEquals(1, store.find("g", A0).offset());
        }
    }

    @Test
    void behavesLikeAMapAndTheJournalStaysSmall() throws IOException {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        Map<String, Long> model = new HashMap<>();
        MemoryLimit memory = MemoryLimit.none();
        OffsetStore store = OffsetStore.open(dir, 2000, memory);
        try {
            for (int i = 0; i < 1500; i++) {
                String group = "g" + random.nextInt(3);
                TopicPartition partition = new TopicPartition("t", random.nextInt(4));
                store.commit(group, Map.of(partition, new CommittedOffset(i, null)));
                model.put(group + partition, (long) i);
                if (random.nextInt(20) == 0) {
                    String deleted = "g" + random.nextInt(3);
                    store.deleteGroup(deleted);
                    model.keySet().removeIf(key -> key.startsWith(deleted));
                }
                assertTrue(Files.size(dir.resolve("offsets.journal")) < 3000, "seed " + seed);
                if (random.nextInt(100) == 0) {
                    store.close();
                    long used = memory.used();
                    memory = MemoryLimit.none();
                    store = OffsetStore.open(dir, 2000, memory);
                    assertEquals(used, memory.used(), "seed " + seed);
                }
                String readGroup = "g" + random.nextInt(3);
                CommittedOffset found = store.find(readGroup, partition);
                assertEquals(model.get(readGroup + partition), found == null ? null : found.offset(), "seed " + seed);
            }
        } finally {
            store.close();
        }
    }

    /** Otherwise the broker could run out of memory, and then again at every start. */
    @Test
    void tooManyOffsetsAreRefusedButKnownOnesCanChange() throws IOException {
        MemoryLimit memory = new MemoryLimit("offsets", 100_000);
        String note = "x".repeat(4000);
        try (OffsetStore store = OffsetStore.open(dir, 2000, memory)) {
            int groups = 0;
            while (tryCommit(store, "g" + groups, 0, 1, note)) {
                groups++;
                assertTrue(groups < 100);
            }
            assertTrue(groups >= 10, groups + " groups");
            assertTrue(memory.used() <= 50_000, memory.used() + " bytes");
            assertNull(store.find("g" + groups, A0));

            assertTrue(tryCommit(store, "g0", 0, 2, note));
            assertTrue(tryCommit(store, "g0", 1, 2, note)); // a known group can use more
            int partitions = 2;
            while (tryCommit(store, "g0", partitions, 2, note)) {
                partitions++;
                assertTrue(partitions < 100);
            }
            assertTrue(memory.used() <= 100_000, memory.used() + " bytes");
            for (int i = 0; i < partitions; i++) {
                assertTrue(tryCommit(store, "g0", i, 3, note));
            }
            store.commitPromised("promised", Map.of(A0, new CommittedOffset(4, note)));
            assertEquals(4, store.find("promised", A0).offset());

            store.delete("g0", Set.of(A0, A1)); // also makes up for the promised ones
            assertTrue(tryCommit(store, "g0", 1, 5, "short"));
            store.deleteTopic("a");
            assertEquals(0, memory.used());
        }
    }

    private static boolean tryCommit(OffsetStore store, String group, int partition, long offset, String note)
            throws IOException {
        try {
            store.commit(group, Map.of(new TopicPartition("a", partition), new CommittedOffset(offset, note)));
            return true;
        } catch (OffsetsFullException e) {
            return false;
        }
    }

    @Test
    void closedStoreRefusesCommits() throws IOException {
        OffsetStore store = OffsetStore.open(dir);
        store.close();
        assertThrows(IOException.class, () -> store.commit("g", Map.of(A0, new CommittedOffset(1, null))));
    }
}
