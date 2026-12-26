package broker.util;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.function.BooleanSupplier;

/** Work that has to go on for as long as the broker runs, whatever happens. */
public final class Background {
    private static final Logger LOG = System.getLogger(Background.class.getName());

    private Background() {
    }

    /**
     * Repeats the work in its own thread, with this pause before each time, until {@code isClosed} says so. A thread
     * that ends because of an unexpected error is easily overlooked: messages would not be flushed any more, for
     * example. So errors are only logged.
     */
    public static void repeat(String name, long pauseMillis, BooleanSupplier isClosed, Runnable work) {
        Thread.ofPlatform().daemon().name(name).start(() -> {
            try {
                Thread.sleep(pauseMillis);
                while (!isClosed.getAsBoolean()) {
                    survive(name, work);
                    Thread.sleep(pauseMillis);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
    }

    /** Runs the work and logs whatever it throws, even if Java has run out of memory. */
    public static void survive(String name, Runnable work) {
        try {
            work.run();
        } catch (Throwable e) {
            try {
                LOG.log(Level.ERROR, "Unexpected error in " + name + ", which goes on", e);
            } catch (Throwable another) {
                // Logging needs memory too. Going on matters more.
            }
        }
    }
}
