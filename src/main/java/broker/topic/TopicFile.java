package broker.topic;

import broker.log.CheckedFile;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/** The list of topics on disk: a format line and one "name partitions" line per topic. */
final class TopicFile {
    private static final String FORMAT_LINE = "topics 1\n";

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
    List<Topic> load() throws IOException {
        String content = file.read();
        if (content == null) {
            return List.of();
        }
        if (!content.startsWith(FORMAT_LINE)) {
            throw file.damaged("unknown format");
        }
        List<Topic> topics = new ArrayList<>();
        for (String line : content.substring(FORMAT_LINE.length()).lines().toList()) {
            int space = line.indexOf(' ');
            try {
                topics.add(new Topic(line.substring(0, space), Integer.parseInt(line.substring(space + 1))));
            } catch (IllegalArgumentException | IndexOutOfBoundsException e) {
                throw file.damaged("bad line: " + line);
            }
        }
        return topics;
    }

    void save(Collection<Topic> topics) throws IOException {
        StringBuilder content = new StringBuilder(FORMAT_LINE);
        for (Topic topic : topics) {
            content.append(topic.name()).append(' ').append(topic.partitionCount()).append('\n');
        }
        file.write(content.toString());
    }
}
