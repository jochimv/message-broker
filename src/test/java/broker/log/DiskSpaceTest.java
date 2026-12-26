package broker.log;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DiskSpaceTest {
    private long free = 1500;
    private final DiskSpace space = new DiskSpace(1000, () -> {
        if (free < 0) {
            throw new IOException("unknown");
        }
        return free;
    });

    @Test
    void someSpaceAlwaysStaysFree() {
        space.check();
        assertTrue(space.tryUse(300));
        assertFalse(space.tryUse(201)); // what was written since the check counts too
        assertTrue(space.tryUse(200));
        assertFalse(space.tryUse(1));

        free = 1000;
        space.check();
        assertFalse(space.tryUse(1));
        free = 1050;
        space.check();
        assertFalse(space.tryUse(1)); // not clearly better yet
        free = 1100;
        space.check();
        assertTrue(space.tryUse(100));
        assertFalse(space.tryUse(1));
    }

    @Test
    void anUnknownAmountChangesNothing() {
        space.check();
        free = -1;
        space.check();
        assertTrue(space.tryUse(500));
        assertFalse(space.tryUse(1));
    }

    @Test
    void realDisk(@TempDir Path dir) throws IOException {
        assertTrue(DiskSpace.watch(dir, 1, () -> true).tryUse(1));
        assertFalse(DiskSpace.watch(dir, Long.MAX_VALUE, () -> true).tryUse(1));
        assertTrue(DiskSpace.watch(dir, 0, () -> true).tryUse(Long.MAX_VALUE));
        assertTrue(DiskSpace.watch(dir, 0, () -> true).tryUse(Long.MAX_VALUE));
    }
}
