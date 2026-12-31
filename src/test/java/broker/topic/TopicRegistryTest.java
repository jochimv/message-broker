package broker.topic;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TopicRegistryTest {
    @TempDir
    Path dir;

    @Test
    void topicsSurviveReopening() throws IOException {
        Path dataDir = dir.resolve("not/created/yet");
        TopicRegistry registry = TopicRegistry.open(dataDir);
        assertTrue(registry.create(new Topic("orders", 3)));
        assertTrue(registry.create(new Topic("events", 1)));

        TopicRegistry reopened = TopicRegistry.open(dataDir);
        assertEquals(List.of(new Topic("events", 1), new Topic("orders", 3)), reopened.all());
        assertEquals(new Topic("orders", 3), reopened.find("orders"));
        assertNull(reopened.find("Orders"));
    }

    @Test
    void allTopicsTogetherHaveALimitedNumberOfPartitions() throws IOException {
        TopicRegistry registry = TopicRegistry.open(dir, 10);
        assertTrue(registry.create(new Topic("a", 6)));
        assertThrows(TooManyPartitionsException.class, () -> registry.create(new Topic("b", 5)));
        assertNull(registry.find("b"));
        assertTrue(registry.create(new Topic("b", 3)));
        assertThrows(TooManyPartitionsException.class, () -> registry.addPartitions("b", 5));
        assertEquals(3, registry.find("b").partitionCount());
        assertTrue(registry.addPartitions("b", 4));
        registry.finishDeletion(registry.startDeletion("a"));
        assertTrue(registry.create(new Topic("c", 6)));

        TopicRegistry smaller = TopicRegistry.open(dir, 5); // with less memory, everything that exists still works
        assertEquals(6, smaller.find("c").partitionCount());
        assertThrows(TooManyPartitionsException.class, () -> smaller.create(new Topic("d", 1)));
    }

    @Test
    void existingTopicIsNotReplaced() throws IOException {
        TopicRegistry registry = TopicRegistry.open(dir);
        assertTrue(registry.create(new Topic("orders", 3)));
        assertFalse(registry.create(new Topic("orders", 5)));
        assertEquals(3, registry.find("orders").partitionCount());
        assertEquals(3, TopicRegistry.open(dir).find("orders").partitionCount());
    }

    /** Otherwise both would use the same files on Windows, and confirmed messages would be lost. */
    @Test
    void namesThatDifferOnlyInCaseAreTheSame() throws IOException {
        TopicRegistry registry = TopicRegistry.open(dir);
        registry.create(new Topic("orders", 1));
        assertFalse(registry.create(new Topic("Orders", 1)));
        assertTrue(registry.create(new Topic("orders2", 1)));
        Topic orders = registry.startDeletion("orders");
        assertFalse(registry.create(new Topic("ORDERS", 1))); // the files still exist
        registry.finishDeletion(orders);
        assertTrue(registry.create(new Topic("ORDERS", 1)));
    }

    @Test
    void deletedTopicIsHiddenButKeepsItsNameUntilItsDataIsGone() throws IOException {
        TopicRegistry registry = TopicRegistry.open(dir);
        Topic orders = new Topic("orders", 3);
        registry.create(orders);
        registry.create(new Topic("events", 1));
        assertNull(registry.startDeletion("missing"));
        assertEquals(orders, registry.startDeletion("orders"));

        for (TopicRegistry current : List.of(registry, TopicRegistry.open(dir))) {
            assertNull(current.find("orders"));
            assertEquals(List.of(new Topic("events", 1)), current.all());
            assertEquals(List.of(orders), current.deleting());
            assertFalse(current.create(new Topic("orders", 1)));
            assertEquals(orders, current.startDeletion("orders")); // so a failed deletion can be repeated
        }

        registry.finishDeletion(orders);
        assertEquals(List.of(), TopicRegistry.open(dir).deleting());
        assertNull(registry.startDeletion("orders"));
        assertTrue(registry.create(new Topic("orders", 1)));
        assertEquals(1, TopicRegistry.open(dir).find("orders").partitionCount());
    }

    @Test
    void topicWhoseDeletionCannotBeSavedStays() throws IOException {
        TopicRegistry registry = TopicRegistry.open(dir);
        registry.create(new Topic("orders", 3));
        Files.createDirectory(dir.resolve("topics.meta.tmp")); // makes writing the temporary file fail
        assertThrows(IOException.class, () -> registry.startDeletion("orders"));
        assertEquals(3, registry.find("orders").partitionCount());
        assertEquals(List.of(), registry.deleting());
    }

    @Test
    void topicThatCannotBeSavedIsNotCreated() throws IOException {
        TopicRegistry registry = TopicRegistry.open(dir);
        Files.createDirectory(dir.resolve("topics.meta.tmp")); // makes writing the temporary file fail
        assertThrows(IOException.class, () -> registry.create(new Topic("orders", 3)));
        assertNull(registry.find("orders"));
    }

    @Test
    void onlyOneOfManySimultaneousCreatesWins() throws Exception {
        TopicRegistry registry = TopicRegistry.open(dir);
        try (ExecutorService executor = Executors.newFixedThreadPool(8)) {
            List<Future<Boolean>> results = new ArrayList<>();
            for (int i = 0; i < 80; i++) {
                Topic topic = new Topic("topic-" + i % 10, 1 + i);
                results.add(executor.submit(() -> registry.create(topic)));
            }
            int created = 0;
            for (Future<Boolean> result : results) {
                created += result.get() ? 1 : 0;
            }
            assertEquals(10, created);
        }
        assertEquals(registry.all(), TopicRegistry.open(dir).all());
        assertEquals(10, registry.all().size());
    }
}
