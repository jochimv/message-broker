package broker.log;

import java.io.IOException;
import java.nio.file.Path;

/**
 * Gives every producer an ID that was never used before. IDs are reserved on disk in blocks, so most requests need
 * no write. After a restart the rest of the last block is skipped.
 */
public final class ProducerIds {
    static final int BLOCK_SIZE = 1000;
    private static final String PREFIX = "next ";

    private final CheckedFile file;
    private long next;
    private long reservedEnd;

    private ProducerIds(CheckedFile file, long next) {
        this.file = file;
        this.next = next;
        this.reservedEnd = next;
    }

    /** @throws IOException if the file is damaged. Starting again at 0 could mix up old and new producers. */
    public static ProducerIds open(Path dataDir) throws IOException {
        CheckedFile file = new CheckedFile(dataDir.resolve("producer-ids.meta"));
        String content = file.read();
        if (content == null) {
            return new ProducerIds(file, 0);
        }
        try {
            if (!content.startsWith(PREFIX)) {
                throw file.damaged("unknown format");
            }
            return new ProducerIds(file, Long.parseLong(content.substring(PREFIX.length()).trim()));
        } catch (NumberFormatException e) {
            throw file.damaged("unknown format");
        }
    }

    public synchronized long next() throws IOException {
        if (next == reservedEnd) {
            file.write(PREFIX + (reservedEnd + BLOCK_SIZE) + "\n");
            reservedEnd += BLOCK_SIZE;
        }
        return next++;
    }
}
