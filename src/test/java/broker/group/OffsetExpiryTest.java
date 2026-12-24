package broker.group;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import broker.group.Group.JoinResult;
import broker.group.Group.Protocol;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class OffsetExpiryTest {
    private static final long HOUR = TimeUnit.HOURS.toNanos(1);

    @TempDir
    Path dir;

    private final GroupCoordinator groups = new GroupCoordinator();

    @Test
    void onlyUnusedGroupsAreForgotten() throws Exception {
        try (OffsetStore store = OffsetStore.open(dir)) {
            OffsetExpiry expiry = new OffsetExpiry(groups, store, TimeUnit.HOURS.toMillis(10));
            commit(store, "old");
            commit(store, "member");
            JoinResult member = groups.use("member", OffsetExpiryTest::join);
            long now = System.nanoTime();

            expiry.check(now + 9 * HOUR);
            assertEquals(Set.of("old", "member"), store.groupIds());
            expiry.check(now + 11 * HOUR);
            assertEquals(Set.of("member"), store.groupIds());

            groups.use("member", group -> group.leave(member.memberId(), null));
            expiry.check(now + 20 * HOUR); // 9 hours after it was last seen with a member
            assertEquals(Set.of("member"), store.groupIds());
            expiry.check(now + 22 * HOUR);
            assertEquals(Set.of(), store.groupIds());
        }
        try (OffsetStore store = OffsetStore.open(dir)) {
            assertEquals(Set.of(), store.groupIds());
        }
    }

    @Test
    void worksInTheBackgroundAndACommitCountsAsUse() throws Exception {
        try (OffsetStore store = OffsetStore.open(dir)) {
            commit(store, "old");
            new OffsetExpiry(groups, store, 1000).start();
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (store.groupIds().contains("old")) {
                assertTrue(System.nanoTime() < end, "not forgotten");
                commit(store, "active");
                Thread.sleep(20);
            }
            assertEquals(Set.of("active"), store.groupIds());
        }
    }

    private static JoinResult join(Group group) throws InterruptedException {
        return group.join("", null, "client", false, 100_000_000, 1000, "consumer",
                List.of(new Protocol("range", new byte[0])));
    }

    private static void commit(OffsetStore store, String group) throws IOException {
        store.commit(group, Map.of(new TopicPartition("t", 0), new CommittedOffset(1, null)));
    }
}
