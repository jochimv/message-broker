package broker.group;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import broker.group.Group.JoinResult;
import broker.group.Group.Protocol;
import broker.protocol.ErrorCode;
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
        GroupCoordinator groups = new GroupCoordinator(10);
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

    /** A group that is forgotten while somebody joins it would lose this member. */
    @Test
    void joiningIsSafeWhileGroupsAreForgotten() throws Exception {
        GroupCoordinator groups = new GroupCoordinator(1); // cleans up all the time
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
