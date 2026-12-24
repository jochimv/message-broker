package broker.topic;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TopicFileTest {
    private static final TopicFile.Content NOTHING = new TopicFile.Content(List.of(), List.of());
    private static final List<Topic> DELETING = List.of(new Topic("old", 2), new Topic("deleting", 1));
    private static final List<Topic> TOPICS = List.of(new Topic("orders", 3), new Topic("a.b_c-1", 10_000));

    @TempDir
    Path dir;

    @Test
    void settingsAreKept() throws IOException {
        TopicSettings settings = TopicSettings.DEFAULT.with("retention.bytes", "5000").with("retention.ms", "-1")
                .with("cleanup.policy", "compact");
        List<Topic> topics = List.of(new Topic("a", 1, settings), new Topic("b", 2));
        List<Topic> deleting = List.of(new Topic("c", 3, settings));
        new TopicFile(dir).save(topics, deleting);
        assertEquals(new TopicFile.Content(topics, deleting), new TopicFile(dir).load());
    }

    @Test
    void missingFileMeansNoTopics() throws IOException {
        assertEquals(NOTHING, new TopicFile(dir).load());
    }

    @Test
    void savedTopicsAreLoadedAgain() throws IOException {
        new TopicFile(dir).save(TOPICS, DELETING);
        assertEquals(new TopicFile.Content(TOPICS, DELETING), new TopicFile(dir).load());

        new TopicFile(dir).save(List.of(), List.of());
        assertEquals(NOTHING, new TopicFile(dir).load());
    }

    @Test
    void unfinishedTemporaryFileIsIgnored() throws IOException {
        new TopicFile(dir).save(TOPICS, DELETING);
        Files.writeString(dir.resolve("topics.meta.tmp"), "topics 1\nord");
        assertEquals(new TopicFile.Content(TOPICS, DELETING), new TopicFile(dir).load());
    }

    @Test
    void fileCutAtAnyPositionIsRefused() throws IOException {
        new TopicFile(dir).save(TOPICS, DELETING);
        Path file = dir.resolve("topics.meta");
        byte[] valid = Files.readAllBytes(file);
        for (int length = 0; length < valid.length; length++) {
            Files.write(file, Arrays.copyOf(valid, length));
            assertThrows(IOException.class, () -> new TopicFile(dir).load(), "cut to " + length + " bytes");
        }
    }

    @Test
    void anyChangedByteIsRefused() throws IOException {
        new TopicFile(dir).save(TOPICS, DELETING);
        Path file = dir.resolve("topics.meta");
        byte[] valid = Files.readAllBytes(file);
        for (int i = 0; i < valid.length; i++) {
            byte[] changed = valid.clone();
            changed[i] ^= 1;
            Files.write(file, changed);
            assertThrows(IOException.class, () -> new TopicFile(dir).load(), "changed byte " + i);
        }
    }
}
