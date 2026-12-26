package broker.log;

import broker.util.Background;
import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.function.BooleanSupplier;

/**
 * Tells when to refuse new messages, so that the disk never gets completely full. After a write that failed, a
 * partition is unusable until the next start. And the offsets of consumers, the ends of transactions and the deletion
 * of old messages need a little space too.
 */
public final class DiskSpace {
    /** For tests, and for those who do not want this. */
    public static final DiskSpace UNLIMITED = new DiskSpace(0, () -> Long.MAX_VALUE);
    private static final Logger LOG = System.getLogger(DiskSpace.class.getName());
    private static final long CHECK_MILLIS = 1000;

    interface Source {
        long freeBytes() throws IOException;
    }

    private final long minFreeBytes;
    private final Source source;
    /** How much more may be written until the next check. */
    private long left; // guarded by this
    private boolean isLow; // guarded by this

    DiskSpace(long minFreeBytes, Source source) {
        this.minFreeBytes = minFreeBytes;
        this.source = source;
        this.left = Long.MAX_VALUE;
    }

    /** Checks the disk regularly from now on, until {@code isClosed} says so. */
    public static DiskSpace watch(Path directory, long minFreeBytes, BooleanSupplier isClosed) throws IOException {
        if (minFreeBytes == 0) {
            return UNLIMITED;
        }
        FileStore store = Files.getFileStore(directory);
        DiskSpace space = new DiskSpace(minFreeBytes, store::getUsableSpace);
        space.check();
        Background.repeat("disk-space", CHECK_MILLIS, isClosed, space::check);
        return space;
    }

    /** Returns whether so much may be written now. */
    public synchronized boolean tryUse(long bytes) {
        if (minFreeBytes == 0) {
            return true;
        }
        if (isLow || bytes > left) {
            return false;
        }
        left -= bytes;
        return true;
    }

    void check() {
        long free;
        try {
            free = source.freeBytes();
        } catch (IOException e) {
            LOG.log(Level.DEBUG, "Cannot find out how much space is left", e);
            return;
        }
        synchronized (this) {
            left = Math.max(0, free - minFreeBytes);
            // It has to become clearly better, or this would change all the time.
            boolean low = left == 0 || isLow && left < minFreeBytes / 10;
            if (low && !isLow) {
                LOG.log(Level.ERROR, "The disk is almost full. New messages are refused until more than "
                        + minFreeBytes + " bytes are free");
            } else if (!low && isLow) {
                LOG.log(Level.INFO, "There is enough space on the disk again");
            }
            isLow = low;
        }
    }
}
