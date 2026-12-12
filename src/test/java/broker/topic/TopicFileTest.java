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
    private static final List<Topic> TOPICS = List.of(new Topic("orders", 3), new Topic("a.b_c-1", 10_000));

    @TempDir
    Path dir;

    @Test
    void missingFileMeansNoTopics() throws IOException {
        assertEquals(List.of(), new TopicFile(dir).load());
    }

    @Test
    void savedTopicsAreLoadedAgain() throws IOException {
        new TopicFile(dir).save(TOPICS);
        assertEquals(TOPICS, new TopicFile(dir).load());

        new TopicFile(dir).save(List.of());
        assertEquals(List.of(), new TopicFile(dir).load());
    }

    @Test
    void unfinishedTemporaryFileIsIgnored() throws IOException {
        new TopicFile(dir).save(TOPICS);
        Files.writeString(dir.resolve("topics.meta.tmp"), "topics 1\nord");
        assertEquals(TOPICS, new TopicFile(dir).load());
    }

    @Test
    void fileCutAtAnyPositionIsRefused() throws IOException {
        new TopicFile(dir).save(TOPICS);
        Path file = dir.resolve("topics.meta");
        byte[] valid = Files.readAllBytes(file);
        for (int length = 0; length < valid.length; length++) {
            Files.write(file, Arrays.copyOf(valid, length));
            assertThrows(IOException.class, () -> new TopicFile(dir).load(), "cut to " + length + " bytes");
        }
    }

    @Test
    void anyChangedByteIsRefused() throws IOException {
        new TopicFile(dir).save(TOPICS);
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
