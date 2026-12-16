package broker.log;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.OpenOption;
import java.nio.file.Path;

/** Opens log files. Tests replace it to simulate a power loss. */
interface FileOpener {
    FileChannel open(Path file, OpenOption... options) throws IOException;
}
