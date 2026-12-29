package broker.util;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.text.MessageFormat;
import java.util.ArrayList;
import java.util.List;
import java.util.ResourceBundle;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class ErrorLogTest {
    private final List<String> lines = new ArrayList<>();
    private long now;

    private final System.Logger log = new System.Logger() {
        @Override
        public String getName() {
            return "test";
        }

        @Override
        public boolean isLoggable(Level level) {
            return true;
        }

        @Override
        public void log(Level level, ResourceBundle bundle, String message, Throwable thrown) {
            lines.add(message + ": " + thrown.getMessage());
        }

        @Override
        public void log(Level level, ResourceBundle bundle, String format, Object... parameters) {
            lines.add(MessageFormat.format(format, parameters));
        }
    };

    @Test
    void theSameErrorIsLoggedOnceAMinute() {
        ErrorLog limited = new ErrorLog(() -> now);
        for (int i = 0; i < 500; i++) {
            limited.add(log, "Cannot write a", new IOException("disk"));
            limited.add(log, "Cannot write b", new IOException("disk"));
        }
        assertEquals(List.of("Cannot write a: disk", "Cannot write b: disk"), lines);

        now += TimeUnit.MINUTES.toNanos(1);
        limited.add(log, "Cannot write a", new IOException("disk"));
        assertEquals(List.of("Left out 998 errors, because they were repeated or too many", "Cannot write a: disk"),
                lines.subList(2, lines.size()));
    }

    @Test
    void manyDifferentErrorsAreLimitedToo() {
        ErrorLog limited = new ErrorLog(() -> now);
        for (int i = 0; i < 1000; i++) {
            limited.add(log, "Cannot write " + i, new IOException("disk"));
        }
        assertEquals(ErrorLog.PER_MINUTE, lines.size());
    }
}
