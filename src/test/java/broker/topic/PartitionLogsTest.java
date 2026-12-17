package broker.topic;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import broker.log.LogSettings;
import broker.log.TestBatches;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PartitionLogsTest {
    @TempDir
    Path dir;

    private TopicRegistry topics;

    @BeforeEach
    void createTopics() throws IOException {
        topics = TopicRegistry.open(dir);
        topics.create(new Topic("a", 2));
        topics.create(new Topic("a-1", 1));
    }

    @Test
    void unknownTopicsAndPartitionsAreNotFound() throws IOException {
        try (PartitionLogs logs = PartitionLogs.open(dir, topics, LogSettings.flushAlways(1_000_000))) {
            assertNull(logs.find("missing", 0));
            assertNull(logs.find("a", -1));
            assertNull(logs.find("a", 2));
        }
    }

    @Test
    void everyPartitionHasItsOwnLogThatSurvivesReopening() throws Exception {
        try (PartitionLogs logs = PartitionLogs.open(dir, topics, LogSettings.flushAlways(1_000_000))) {
            assertFalse(Files.exists(dir.resolve("a-0"))); // created on first use
            logs.find("a", 0).append(TestBatches.batch(1, new byte[0]));
            logs.find("a", 1).append(TestBatches.batch(2, new byte[0]));
            logs.find("a-1", 0).append(TestBatches.batch(3, new byte[0]));
            assertSame(logs.find("a", 0), logs.find("a", 0));
        }
        try (PartitionLogs logs = PartitionLogs.open(dir, topics, LogSettings.flushAlways(1_000_000))) {
            assertEquals(1, logs.find("a", 0).endOffset());
            assertEquals(2, logs.find("a", 1).endOffset());
            assertEquals(3, logs.find("a-1", 0).endOffset());
        }
    }

    @Test
    void oneDamagedPartitionDoesNotAffectTheOthers() throws Exception {
        Files.createDirectory(dir.resolve("a-0"));
        Files.write(dir.resolve("a-0").resolve("00000000000000000000.log"), new byte[100]);
        Files.createFile(dir.resolve("a-0").resolve("00000000000000000005.log")); // so the first is not the last
        try (PartitionLogs logs = PartitionLogs.open(dir, topics, LogSettings.flushAlways(1_000_000))) {
            assertThrows(IOException.class, () -> logs.find("a", 0));
            assertThrows(IOException.class, () -> logs.find("a", 0));
            assertEquals(0, logs.find("a", 1).endOffset());
        }
    }
}
