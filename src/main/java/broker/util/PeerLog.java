package broker.util;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Warnings about what clients do wrong. Everybody who can connect can cause them, as fast as they like. So only some
 * of them are logged each second. Otherwise the log could fill the disk, and hide more important messages.
 */
public final class PeerLog {
    static final int PER_SECOND = 20;
    private static final PeerLog ALL = new PeerLog(System::nanoTime);

    private final LongSupplier clock;
    private long secondStart; // guarded by this, like the others
    private int logged;
    private long leftOut;

    PeerLog(LongSupplier clock) {
        this.clock = clock;
        this.secondStart = clock.getAsLong();
    }

    /** @param text with {0} for the first parameter and so on */
    public static void warn(Logger log, String text, Object... parameters) {
        ALL.add(log, text, parameters);
    }

    void add(Logger log, String text, Object... parameters) {
        long missing;
        synchronized (this) {
            long now = clock.getAsLong();
            if (now - secondStart >= TimeUnit.SECONDS.toNanos(1)) {
                secondStart = now;
                logged = 0;
            }
            if (logged == PER_SECOND) {
                leftOut++;
                return;
            }
            logged++;
            missing = leftOut;
            leftOut = 0;
        }
        if (missing > 0) {
            log.log(Level.WARNING, "Left out {0} warnings about clients, because there were too many",
                    String.valueOf(missing));
        }
        log.log(Level.WARNING, text, parameters);
    }
}
