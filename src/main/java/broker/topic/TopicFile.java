package broker.topic;

import broker.log.CheckedFile;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/**
 * The list of topics on disk: a format line and one line per topic with its name, its number of partitions and its
 * settings, such as "orders 3 retention.ms=1000". The line of a topic whose deletion has started ends with
 * " deleting".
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
            try {
                (deleting ? content.deleting : content.topics).add(
                        parse(deleting ? line.substring(0, line.length() - DELETING.length()) : line));
            } catch (IllegalArgumentException | IndexOutOfBoundsException e) {
                throw file.damaged("bad line: " + line);
            }
        }
        return content;
    }

    private static Topic parse(String line) {
        String[] parts = line.split(" ");
        TopicSettings settings = TopicSettings.DEFAULT;
        for (int i = 2; i < parts.length; i++) {
            int equals = parts[i].indexOf('=');
            settings = settings.with(parts[i].substring(0, equals), parts[i].substring(equals + 1));
        }
        return new Topic(parts[0], Integer.parseInt(parts[1]), settings);
    }

    void save(Collection<Topic> topics, Collection<Topic> deleting) throws IOException {
        StringBuilder text = new StringBuilder(FORMAT_LINE);
        for (Topic topic : topics) {
            text.append(format(topic)).append('\n');
        }
        for (Topic topic : deleting) {
            text.append(format(topic)).append(DELETING).append('\n');
        }
        file.write(text.toString());
    }

    private static String format(Topic topic) {
        StringBuilder line = new StringBuilder(topic.name()).append(' ').append(topic.partitionCount());
        for (String name : TopicSettings.NAMES) {
            if (topic.settings().isSet(name)) {
                line.append(' ').append(name).append('=').append(topic.settings().values().get(name));
            }
        }
        return line.toString();
    }
}
