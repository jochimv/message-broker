package broker.util;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.text.MessageFormat;
import java.util.ArrayList;
import java.util.List;
import java.util.ResourceBundle;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class PeerLogTest {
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
            lines.add(message);
        }

        @Override
        public void log(Level level, ResourceBundle bundle, String format, Object... parameters) {
            lines.add(MessageFormat.format(format, parameters));
        }
    };

    @Test
    void onlySomeWarningsAreLoggedEachSecond() {
        PeerLog limited = new PeerLog(() -> now);
        for (int i = 0; i < 1000; i++) {
            limited.add(log, "warning {0}", i);
        }
        assertEquals(PeerLog.PER_SECOND, lines.size());
        assertEquals("warning 19", lines.get(19));

        now += TimeUnit.SECONDS.toNanos(1);
        limited.add(log, "another");
        limited.add(log, "and another");
        assertEquals(List.of("Left out 980 warnings about clients, because there were too many", "another",
                "and another"), lines.subList(20, lines.size()));
    }
}
