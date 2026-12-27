package broker.group;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import broker.group.Group.JoinResult;
import broker.group.Group.Protocol;
import broker.protocol.ErrorCode;
import broker.util.MemoryLimit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class GroupCoordinatorTest {

    private static JoinResult join(GroupCoordinator groups, String id) throws InterruptedException {
        return groups.use(id, group -> group.join("", null, "c", false, 30_000, 1000, "consumer",
                List.of(new Protocol("range", new byte[0]))));
    }

    @Test
    void onlyGroupsWithoutMembersAreForgotten() throws Exception {
        GroupCoordinator groups = new GroupCoordinator(10, MemoryLimit.none());
        JoinResult member = join(groups, "used");
        for (int i = 0; i < 100_000; i++) {
            groups.use("unused-" + i, group -> group.commit(-1, "", null, () -> { }));
            assertTrue(groups.ids().size() <= 10);
        }
        assertEquals(ErrorCode.NONE, groups.find("used").sync(1, member.memberId(), null, Map.of()).error());

        for (int i = 0; i < 50; i++) {
            join(groups, "member-" + i);
        }
        assertTrue(groups.ids().size() >= 51);
    }

    /** Otherwise one client could use up all memory with groups that it invents. */
    @Test
    void membersCanOnlyUseSomeMemory() throws Exception {
        MemoryLimit memory = new MemoryLimit("members", 200_000);
        GroupCoordinator groups = new GroupCoordinator(1000, memory);
        JoinResult known = join(groups, "known", 1000, 30_000);
        List<String> joined = new ArrayList<>();
        JoinResult last;
        while ((last = join(groups, "g" + joined.size(), 5_000, 1000)).error() == ErrorCode.NONE) {
            joined.add(last.memberId());
            assertTrue(joined.size() < 100);
        }
        assertEquals(ErrorCode.COORDINATOR_NOT_AVAILABLE, last.error());
        assertTrue(joined.size() >= 10, joined.size() + " joined");
        assertTrue(memory.used() <= 100_000 + 2_000, memory.used() + " used");
        assertEquals(ErrorCode.COORDINATOR_NOT_AVAILABLE, reserve(groups, "g", 5_000).error());

        // The member that was there before can go on, up to the limit for everybody.
        Group group = groups.find("known");
        String id = known.memberId();
        assertEquals(ErrorCode.COORDINATOR_NOT_AVAILABLE,
                group.sync(1, id, null, Map.of(id, new byte[150_000])).error());
        assertEquals(ErrorCode.NONE, group.sync(1, id, null, Map.of(id, new byte[50_000])).error());
        assertEquals(ErrorCode.NONE, group.heartbeat(1, id, null));

        // When the others are gone there is room again, although nobody asks for their groups any more.
        long end = System.nanoTime() + 20_000_000_000L;
        while (join(groups, "new", 5_000, 1000).error() != ErrorCode.NONE) {
            assertTrue(System.nanoTime() < end);
            Thread.sleep(50);
        }
        assertEquals(ErrorCode.NONE, group.heartbeat(1, id, null));
    }

    @Test
    void theMemoryOfFormerMembersIsFree() throws Exception {
        MemoryLimit memory = new MemoryLimit("members", 1_000_000);
        GroupCoordinator groups = new GroupCoordinator(1000, memory);
        for (int i = 0; i < 100; i++) {
            JoinResult member = join(groups, "g", 1000, 30_000);
            String id = member.memberId();
            assertEquals(ErrorCode.NONE, groups.find("g").sync(member.generation(), id, null,
                    Map.of(id, new byte[1000])).error());
            assertTrue(memory.used() > 2000);
            JoinResult reserved = reserve(groups, "g", 0);
            assertEquals(ErrorCode.MEMBER_ID_REQUIRED, reserved.error());
            assertEquals(ErrorCode.NONE, groups.find("g").leave(id, null));
            assertTrue(memory.used() > 0);
            assertEquals(ErrorCode.NONE, groups.find("g").leave(reserved.memberId(), null));
            assertEquals(0, memory.used());
        }
    }

    private static JoinResult join(GroupCoordinator groups, String id, int bytes, int sessionMillis)
            throws InterruptedException {
        return groups.use(id, group -> group.join("", null, "c", false, sessionMillis, 1000, "consumer",
                List.of(new Protocol("range", new byte[bytes]))));
    }

    private static JoinResult reserve(GroupCoordinator groups, String id, int bytes) throws InterruptedException {
        return groups.use(id, group -> group.join("", null, "c", true, 30_000, 1000, "consumer",
                List.of(new Protocol("range", new byte[bytes]))));
    }

    /** A group that is forgotten while somebody joins it would lose this member. */
    @Test
    void joiningIsSafeWhileGroupsAreForgotten() throws Exception {
        GroupCoordinator groups = new GroupCoordinator(1, MemoryLimit.none()); // cleans up all the time
        AtomicBoolean done = new AtomicBoolean();
        try (ExecutorService executor = Executors.newFixedThreadPool(6)) {
            for (int t = 0; t < 2; t++) {
                executor.submit(() -> {
                    while (!done.get()) {
                        groups.use("other", Group::isUnused);
                    }
                });
            }
            List<Future<Void>> joining = new ArrayList<>();
            for (int t = 0; t < 4; t++) {
                String id = "g" + t;
                joining.add(executor.submit(() -> {
                    for (int i = 0; i < 20_000; i++) {
                        JoinResult member = join(groups, id);
                        Group group = groups.find(id);
                        assertEquals(ErrorCode.NONE, group.heartbeat(member.generation(), member.memberId(), null));
                        assertEquals(ErrorCode.NONE, group.leave(member.memberId(), null));
                    }
                    return null;
                }));
            }
            try {
                for (Future<Void> each : joining) {
                    each.get();
                }
            } finally {
                done.set(true);
            }
        }
    }
}
