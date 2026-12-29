package broker.util;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Errors that can happen again with every request, for example for a partition whose file cannot be written. Clients try
 * again many times a second, so each error is logged only once a minute. Otherwise the log could fill a disk that is
 * already almost full.
 */
public final class ErrorLog {
    static final int PER_MINUTE = 50;
    private static final ErrorLog ALL = new ErrorLog(System::nanoTime);

    private final LongSupplier clock;
    private final Set<String> logged = new HashSet<>(); // in this minute; guarded by this, like the others
    private long minuteStart;
    private long leftOut;

    ErrorLog(LongSupplier clock) {
        this.clock = clock;
        this.minuteStart = clock.getAsLong();
    }

    /** @param text says what failed. The same text is not logged again in the same minute */
    public static void error(Logger log, String text, Throwable cause) {
        ALL.add(log, text, cause);
    }

    void add(Logger log, String text, Throwable cause) {
        long missing;
        synchronized (this) {
            long now = clock.getAsLong();
            if (now - minuteStart >= TimeUnit.MINUTES.toNanos(1)) {
                minuteStart = now;
                logged.clear();
            }
            if (logged.size() == PER_MINUTE || !logged.add(text)) {
                leftOut++;
                return;
            }
            missing = leftOut;
            leftOut = 0;
        }
        if (missing > 0) {
            log.log(Level.WARNING, "Left out {0} errors, because they were repeated or too many",
                    String.valueOf(missing));
        }
        log.log(Level.ERROR, text, cause);
    }
}
