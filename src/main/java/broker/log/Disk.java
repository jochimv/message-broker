package broker.log;

import java.io.File;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

public final class Disk {
    private static final boolean WINDOWS = File.separatorChar == '\\';

    private Disk() {
    }

    /**
     * Makes new, renamed and deleted entries of a directory durable. Flushing a file does not do that.
     * Windows cannot open a directory for this, so nothing happens there.
     */
    public static void flushDirectory(Path directory) throws IOException {
        if (WINDOWS) {
            return;
        }
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }
}
