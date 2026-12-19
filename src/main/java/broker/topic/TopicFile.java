package broker.topic;

import broker.log.CheckedFile;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/**
 * The list of topics on disk: a format line and one "name partitions" line per topic. The line of a topic whose
 * deletion has started ends with " deleting".
 */
final class TopicFile {
    private static final String FORMAT_LINE = "topics 1\n";
    private static final String DELETING = " deleting";

    record Content(List<Topic> topics, List<Topic> deleting) {
    }

    private final CheckedFile file;

    TopicFile(Path dataDir) {
        this.file = new CheckedFile(dataDir.resolve("topics.meta"));
    }

    /**
     * Returns no topics if the file does not exist yet.
     *
     * @throws IOException if the file cannot be read or is damaged. It is never silently ignored, because
     *     that would lose topics.
     */
    Content load() throws IOException {
        Content content = new Content(new ArrayList<>(), new ArrayList<>());
        String text = file.read();
        if (text == null) {
            return content;
        }
        if (!text.startsWith(FORMAT_LINE)) {
            throw file.damaged("unknown format");
        }
        for (String line : text.substring(FORMAT_LINE.length()).lines().toList()) {
            boolean deleting = line.endsWith(DELETING);
            String topic = deleting ? line.substring(0, line.length() - DELETING.length()) : line;
            int space = topic.indexOf(' ');
            try {
                (deleting ? content.deleting : content.topics).add(
                        new Topic(topic.substring(0, space), Integer.parseInt(topic.substring(space + 1))));
            } catch (IllegalArgumentException | IndexOutOfBoundsException e) {
                throw file.damaged("bad line: " + line);
            }
        }
        return content;
    }

    void save(Collection<Topic> topics, Collection<Topic> deleting) throws IOException {
        StringBuilder text = new StringBuilder(FORMAT_LINE);
        for (Topic topic : topics) {
            text.append(topic.name()).append(' ').append(topic.partitionCount()).append('\n');
        }
        for (Topic topic : deleting) {
            text.append(topic.name()).append(' ').append(topic.partitionCount()).append(DELETING).append('\n');
        }
        file.write(text.toString());
    }
}
