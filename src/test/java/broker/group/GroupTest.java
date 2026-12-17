package broker.group;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import broker.group.Group.JoinResult;
import broker.group.Group.Protocol;
import broker.group.Group.SyncResult;
import broker.protocol.ErrorCode;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class GroupTest {
    private static final int LONG = 30_000;

    private final Group group = new Group();
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    @AfterEach
    void stop() {
        executor.shutdownNow();
    }

    @Test
    void singleMemberBecomesTheLeader() throws Exception {
        JoinResult joined = join("").get();
        assertEquals(ErrorCode.NONE, joined.error());
        assertEquals(1, joined.generation());
        assertEquals("range", joined.protocol());
        assertEquals(joined.memberId(), joined.leaderId());
        assertEquals(List.of(joined.memberId()), ids(joined));

        assertArrayEquals(new byte[] {7}, sync(joined, Map.of(joined.memberId(), new byte[] {7})).get().assignment());
        assertEquals(ErrorCode.NONE, group.heartbeat(1, joined.memberId()));
        assertEquals(ErrorCode.NONE, group.leave(joined.memberId()));
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, group.heartbeat(1, joined.memberId()));
    }

    @Test
    void secondMemberStartsANewRoundForBoth() throws Exception {
        JoinResult first = stableMember();
        Future<JoinResult> secondJoin = join("");
        awaitHeartbeat(first, ErrorCode.REBALANCE_IN_PROGRESS);
        assertFalse(secondJoin.isDone());

        JoinResult leader = join(first.memberId()).get();
        JoinResult follower = secondJoin.get();
        assertEquals(2, leader.generation());
        assertEquals(2, follower.generation());
        assertEquals(first.memberId(), follower.leaderId());
        assertEquals(2, leader.members().size());
        assertEquals(List.of(), follower.members());

        Future<SyncResult> followerSync = sync(follower, Map.of());
        Thread.sleep(50);
        assertFalse(followerSync.isDone()); // waits for the leader
        sync(leader, Map.of(leader.memberId(), new byte[] {1}, follower.memberId(), new byte[] {2})).get();
        assertArrayEquals(new byte[] {2}, followerSync.get().assignment());
        assertEquals(ErrorCode.ILLEGAL_GENERATION, group.heartbeat(1, first.memberId()));
        assertEquals(ErrorCode.NONE, group.heartbeat(2, first.memberId()));
    }

    @Test
    void remainingMemberTakesOverAfterTheLeaderLeaves() throws Exception {
        JoinResult[] both = stablePair(LONG, LONG);
        group.leave(both[0].memberId());
        assertEquals(ErrorCode.REBALANCE_IN_PROGRESS, group.heartbeat(2, both[1].memberId()));
        JoinResult alone = join(both[1].memberId()).get();
        assertEquals(3, alone.generation());
        assertEquals(both[1].memberId(), alone.leaderId());
        assertEquals(List.of(both[1].memberId()), ids(alone));
    }

    @Test
    void silentMemberIsRemoved() throws Exception {
        JoinResult[] both = stablePair(LONG, 300);
        assertEquals(ErrorCode.NONE, group.heartbeat(2, both[0].memberId()));
        Thread.sleep(400);
        assertEquals(ErrorCode.REBALANCE_IN_PROGRESS, group.heartbeat(2, both[0].memberId()));
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, group.heartbeat(2, both[1].memberId()));
        assertEquals(1, join(both[0].memberId()).get().members().size());
    }

    @Test
    void heartbeatsKeepAMemberInTheGroup() throws Exception {
        JoinResult member = join("", 400, LONG, range()).get();
        sync(member, Map.of()).get();
        for (int i = 0; i < 10; i++) {
            Thread.sleep(80);
            assertEquals(ErrorCode.NONE, group.heartbeat(1, member.memberId()));
        }
    }

    @Test
    void roundDoesNotWaitForeverForAMemberThatDoesNotJoinAgain() throws Exception {
        JoinResult first = join("", LONG, 300, range()).get();
        sync(first, Map.of()).get();
        // The first member stays alive but never joins again. The newcomer gets the group after 300 ms.
        JoinResult second = join("", LONG, 300, range()).get(10, TimeUnit.SECONDS);
        assertEquals(List.of(second.memberId()), ids(second));
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, group.heartbeat(2, first.memberId()));
    }

    @Test
    void followersDoNotWaitForeverForALeaderThatDisappears() throws Exception {
        JoinResult first = join("", 400, LONG, range()).get();
        sync(first, Map.of()).get();
        Future<JoinResult> secondJoin = join("");
        awaitHeartbeat(first, ErrorCode.REBALANCE_IN_PROGRESS);
        join(first.memberId(), 400, LONG, range()).get();
        // The leader never sends the assignments.
        assertEquals(ErrorCode.REBALANCE_IN_PROGRESS,
                sync(secondJoin.get(), Map.of()).get(10, TimeUnit.SECONDS).error());
        JoinResult alone = join(secondJoin.get().memberId()).get();
        assertEquals(alone.memberId(), alone.leaderId());
    }

    @Test
    void repeatedJoinGetsTheSameAnswer() throws Exception {
        JoinResult[] both = stablePair(LONG, LONG);
        JoinResult again = join(both[1].memberId()).get();
        assertEquals(2, again.generation());
        assertEquals(ErrorCode.NONE, group.heartbeat(2, both[0].memberId())); // no new round
        assertArrayEquals(new byte[] {2}, sync(again, Map.of()).get().assignment());
    }

    @Test
    void leaderOrChangedSubscriptionStartsANewRound() throws Exception {
        JoinResult[] both = stablePair(LONG, LONG);
        Future<JoinResult> changed = join(both[1].memberId(), LONG, LONG,
                List.of(new Protocol("range", new byte[] {99})));
        awaitHeartbeat(both[0], ErrorCode.REBALANCE_IN_PROGRESS);
        JoinResult leader = join(both[0].memberId()).get();
        assertEquals(3, leader.generation());
        assertEquals(3, changed.get().generation());
    }

    @Test
    void newMembersCanBeAskedToJoinAgainWithTheirId() throws Exception {
        JoinResult reserved = group.join("", "client", true, LONG, LONG, "consumer", range());
        assertEquals(ErrorCode.MEMBER_ID_REQUIRED, reserved.error());
        assertTrue(reserved.memberId().startsWith("client-"));
        JoinResult joined = join(reserved.memberId()).get();
        assertEquals(ErrorCode.NONE, joined.error());
        assertEquals(reserved.memberId(), joined.memberId());
    }

    @Test
    void unknownMembersAndGenerationsAreRefused() throws Exception {
        JoinResult member = stableMember();
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, join("nobody").get().error());
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, group.sync(1, "nobody", Map.of()).error());
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, group.leave("nobody"));
        assertEquals(ErrorCode.ILLEGAL_GENERATION, group.sync(9, member.memberId(), Map.of()).error());
        assertEquals(ErrorCode.ILLEGAL_GENERATION, group.heartbeat(0, member.memberId()));
    }

    @Test
    void theProtocolMustBeSupportedByAll() throws Exception {
        Protocol range = new Protocol("range", new byte[] {1});
        Protocol sticky = new Protocol("sticky", new byte[] {2});
        JoinResult first = join("", LONG, LONG, List.of(sticky, range)).get();
        assertEquals("sticky", first.protocol());
        assertEquals(ErrorCode.INCONSISTENT_GROUP_PROTOCOL,
                join("", LONG, LONG, List.of(new Protocol("other", new byte[0]))).get().error());
        assertEquals(ErrorCode.INCONSISTENT_GROUP_PROTOCOL, join("", LONG, LONG, List.of()).get().error());
        assertEquals(ErrorCode.INCONSISTENT_GROUP_PROTOCOL,
                group.join("", "c", false, LONG, LONG, "another type", List.of(range)).error());

        Future<JoinResult> second = join("", LONG, LONG, List.of(range));
        awaitHeartbeat(first, ErrorCode.REBALANCE_IN_PROGRESS);
        join(first.memberId(), LONG, LONG, List.of(sticky, range)).get();
        assertEquals("range", second.get().protocol());
    }

    @Test
    void onlyCurrentMembersMayCommit() throws Exception {
        List<String> commits = new ArrayList<>();
        assertEquals(ErrorCode.NONE, group.commit(-1, "", () -> commits.add("no group members")));

        JoinResult[] both = stablePair(LONG, LONG);
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, group.commit(-1, "", () -> commits.add("x")));
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, group.commit(2, "nobody", () -> commits.add("x")));
        assertEquals(ErrorCode.ILLEGAL_GENERATION, group.commit(1, both[0].memberId(), () -> commits.add("x")));
        assertEquals(ErrorCode.NONE, group.commit(2, both[0].memberId(), () -> commits.add("stable")));

        group.leave(both[1].memberId()); // the other one may finish its work before it joins again
        assertEquals(ErrorCode.NONE, group.commit(2, both[0].memberId(), () -> commits.add("joining")));
        assertEquals(List.of("no group members", "stable", "joining"), commits);
    }

    /** Members come, go and disappear at random. Everybody who gets partitions must agree on who owns what. */
    @Test
    void membersAlwaysAgreeOnTheAssignment() throws Exception {
        long seed = System.nanoTime();
        Map<Integer, Map<String, Byte>> assignedByGeneration = new ConcurrentHashMap<>();
        Map<Integer, Map<String, Byte>> receivedByGeneration = new ConcurrentHashMap<>();
        List<Future<Integer>> workers = new ArrayList<>();
        for (int w = 0; w < 8; w++) {
            Random random = new Random(seed + w);
            workers.add(executor.submit(() -> {
                int rounds = 0;
                String id = "";
                long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                while (System.nanoTime() < end) {
                    JoinResult joined = group.join(id, "c", false, 150, 200, "consumer", range());
                    if (joined.error() != ErrorCode.NONE) {
                        id = "";
                        continue;
                    }
                    id = joined.memberId();
                    if (random.nextInt(10) == 0) {
                        id = ""; // disappears between joining and syncing
                        continue;
                    }
                    Map<String, byte[]> assignments = new HashMap<>();
                    byte next = 1;
                    for (var member : joined.members()) {
                        assignments.put(member.memberId(), new byte[] {next});
                        assignedByGeneration.computeIfAbsent(joined.generation(), g -> new ConcurrentHashMap<>())
                                .put(member.memberId(), next++);
                    }
                    SyncResult synced = group.sync(joined.generation(), id, assignments);
                    if (synced.error() != ErrorCode.NONE) {
                        continue;
                    }
                    rounds++;
                    receivedByGeneration.computeIfAbsent(joined.generation(), g -> new ConcurrentHashMap<>())
                            .put(id, synced.assignment()[0]);
                    int heartbeats = random.nextInt(5);
                    ErrorCode error = ErrorCode.NONE;
                    while (error == ErrorCode.NONE && heartbeats-- > 0) {
                        Thread.sleep(10);
                        error = group.heartbeat(joined.generation(), id);
                    }
                    if (error == ErrorCode.NONE && random.nextInt(3) == 0) {
                        if (random.nextBoolean()) {
                            group.leave(id);
                        }
                        id = "";
                    }
                }
                return rounds;
            }));
        }
        int rounds = 0;
        for (Future<Integer> worker : workers) {
            rounds += worker.get();
        }
        assertTrue(rounds > 20, "seed " + seed + ", only " + rounds + " rounds");
        receivedByGeneration.forEach((generation, received) -> received.forEach((id, assignment) ->
                assertEquals(assignedByGeneration.get(generation).get(id), assignment, "seed " + seed)));
    }

    private JoinResult stableMember() throws Exception {
        JoinResult member = join("").get();
        sync(member, Map.of()).get();
        return member;
    }

    /** Returns the leader, with assignment 1, and a second member, with assignment 2, in generation 2. */
    private JoinResult[] stablePair(int leaderSession, int followerSession) throws Exception {
        JoinResult first = join("", leaderSession, LONG, range()).get();
        sync(first, Map.of()).get();
        Future<JoinResult> secondJoin = join("", followerSession, LONG, range());
        awaitHeartbeat(first, ErrorCode.REBALANCE_IN_PROGRESS);
        JoinResult leader = join(first.memberId(), leaderSession, LONG, range()).get();
        JoinResult follower = secondJoin.get();
        assertNotEquals(leader.memberId(), follower.memberId());
        sync(leader, Map.of(leader.memberId(), new byte[] {1}, follower.memberId(), new byte[] {2})).get();
        assertEquals(ErrorCode.NONE, sync(follower, Map.of()).get().error());
        return new JoinResult[] {leader, follower};
    }

    private void awaitHeartbeat(JoinResult member, ErrorCode expected) throws InterruptedException {
        while (group.heartbeat(member.generation(), member.memberId()) != expected) {
            Thread.sleep(5);
        }
    }

    private Future<JoinResult> join(String memberId) {
        return join(memberId, LONG, LONG, range());
    }

    private Future<JoinResult> join(String memberId, int session, int rebalance, List<Protocol> protocols) {
        return executor.submit(() -> group.join(memberId, "c", false, session, rebalance, "consumer", protocols));
    }

    private Future<SyncResult> sync(JoinResult member, Map<String, byte[]> assignments) {
        return executor.submit(() -> group.sync(member.generation(), member.memberId(), assignments));
    }

    private static List<Protocol> range() {
        return List.of(new Protocol("range", new byte[] {1}));
    }

    private static List<String> ids(JoinResult result) {
        return result.members().stream().map(Group.MemberMetadata::memberId).toList();
    }
}
