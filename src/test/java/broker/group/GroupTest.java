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
import broker.util.MemoryLimit;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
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

    private final Group group = new Group("g", MemoryLimit.none());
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
        assertEquals(ErrorCode.NONE, group.heartbeat(1, joined.memberId(), null));
        assertEquals(ErrorCode.NONE, group.leave(joined.memberId(), null));
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, group.heartbeat(1, joined.memberId(), null));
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
        assertEquals(ErrorCode.ILLEGAL_GENERATION, group.heartbeat(1, first.memberId(), null));
        assertEquals(ErrorCode.NONE, group.heartbeat(2, first.memberId(), null));
    }

    @Test
    void remainingMemberTakesOverAfterTheLeaderLeaves() throws Exception {
        JoinResult[] both = stablePair(LONG, LONG);
        group.leave(both[0].memberId(), null);
        assertEquals(ErrorCode.REBALANCE_IN_PROGRESS, group.heartbeat(2, both[1].memberId(), null));
        JoinResult alone = join(both[1].memberId()).get();
        assertEquals(3, alone.generation());
        assertEquals(both[1].memberId(), alone.leaderId());
        assertEquals(List.of(both[1].memberId()), ids(alone));
    }

    @Test
    void silentMemberIsRemoved() throws Exception {
        JoinResult[] both = stablePair(LONG, 300);
        assertEquals(ErrorCode.NONE, group.heartbeat(2, both[0].memberId(), null));
        Thread.sleep(400);
        assertEquals(ErrorCode.REBALANCE_IN_PROGRESS, group.heartbeat(2, both[0].memberId(), null));
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, group.heartbeat(2, both[1].memberId(), null));
        assertEquals(1, join(both[0].memberId()).get().members().size());
    }

    @Test
    void heartbeatsKeepAMemberInTheGroup() throws Exception {
        JoinResult member = join("", 2000, LONG, range()).get();
        sync(member, Map.of()).get();
        for (int i = 0; i < 10; i++) { // longer than the limit in total
            Thread.sleep(300); // far below it, because a busy computer can make this much longer
            assertEquals(ErrorCode.NONE, group.heartbeat(1, member.memberId(), null));
        }
    }

    @Test
    void roundDoesNotWaitForeverForAMemberThatDoesNotJoinAgain() throws Exception {
        JoinResult first = join("", LONG, 300, range()).get();
        sync(first, Map.of()).get();
        // The first member stays alive but never joins again. The newcomer gets the group after 300 ms.
        JoinResult second = join("", LONG, 300, range()).get(10, TimeUnit.SECONDS);
        assertEquals(List.of(second.memberId()), ids(second));
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, group.heartbeat(2, first.memberId(), null));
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
        assertEquals(ErrorCode.NONE, group.heartbeat(2, both[0].memberId(), null)); // no new round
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
        JoinResult reserved = group.join("", null, "client", true, LONG, LONG, "consumer", range());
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
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, group.sync(1, "nobody", null, Map.of()).error());
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, group.leave("nobody", null));
        assertEquals(ErrorCode.ILLEGAL_GENERATION, group.sync(9, member.memberId(), null, Map.of()).error());
        assertEquals(ErrorCode.ILLEGAL_GENERATION, group.heartbeat(0, member.memberId(), null));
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
                group.join("", null, "c", false, LONG, LONG, "another type", List.of(range)).error());

        Future<JoinResult> second = join("", LONG, LONG, List.of(range));
        awaitHeartbeat(first, ErrorCode.REBALANCE_IN_PROGRESS);
        join(first.memberId(), LONG, LONG, List.of(sticky, range)).get();
        assertEquals("range", second.get().protocol());
    }

    @Test
    void onlyCurrentMembersMayCommit() throws Exception {
        List<String> commits = new ArrayList<>();
        assertEquals(ErrorCode.NONE, group.commit(-1, "", null, () -> commits.add("no group members")));

        JoinResult[] both = stablePair(LONG, LONG);
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, group.commit(-1, "", null, () -> commits.add("x")));
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, group.commit(2, "nobody", null, () -> commits.add("x")));
        assertEquals(ErrorCode.ILLEGAL_GENERATION, group.commit(1, both[0].memberId(), null, () -> commits.add("x")));
        assertEquals(ErrorCode.NONE, group.commit(2, both[0].memberId(), null, () -> commits.add("stable")));

        group.leave(both[1].memberId(), null); // the other one may finish its work before it joins again
        assertEquals(ErrorCode.NONE, group.commit(2, both[0].memberId(), null, () -> commits.add("joining")));
        assertEquals(List.of("no group members", "stable", "joining"), commits);
    }

    @Test
    void restartedProgramWithAFixedNameKeepsItsPartitionsUnnoticed() throws Exception {
        for (boolean restartLeader : new boolean[] {false, true}) {
            Named[] both = stableNamedPair();
            Named old = both[restartLeader ? 0 : 1];
            Named other = both[restartLeader ? 1 : 0];
            Named restarted = joinNamed("", old.name, subscription(9, "t")).get();
            assertEquals(ErrorCode.NONE, restarted.join.error());
            assertEquals(both[0].join.generation(), restarted.join.generation());
            assertNotEquals(old.join.memberId(), restarted.join.memberId());
            assertNotEquals(restarted.join.memberId(), restarted.join.leaderId()); // it must not divide them again
            assertArrayEquals(new byte[] {(byte) (restartLeader ? 1 : 2)}, sync(restarted).assignment());
            assertEquals(ErrorCode.NONE, heartbeat(restarted));
            assertEquals(ErrorCode.NONE, heartbeat(other));

            assertEquals(ErrorCode.FENCED_INSTANCE_ID, heartbeat(old));
            assertEquals(ErrorCode.FENCED_INSTANCE_ID, sync(old).error());
            assertEquals(ErrorCode.FENCED_INSTANCE_ID, group.commit(old.join.generation(), old.join.memberId(),
                    old.name, () -> {
                        throw new AssertionError("must not commit");
                    }));
            assertEquals(ErrorCode.FENCED_INSTANCE_ID, group.leave(old.join.memberId(), old.name));
            assertEquals(ErrorCode.FENCED_INSTANCE_ID,
                    joinNamed(old.join.memberId(), old.name, subscription(0, "t")).get().join.error());
            assertEquals(ErrorCode.NONE, heartbeat(other));
            assertEquals(ErrorCode.NONE, group.leave("", "one"));
            assertEquals(ErrorCode.NONE, group.leave("", "two"));
        }
    }

    @Test
    void restartedProgramThatWantsOtherTopicsStartsANewRound() throws Exception {
        Named[] both = stableNamedPair();
        Future<Named> restarted = joinNamed("", "one", subscription(0, "t", "u"));
        while (heartbeat(both[1]) != ErrorCode.REBALANCE_IN_PROGRESS) {
            Thread.sleep(5);
        }
        Named follower = joinNamed(both[1].join.memberId(), "two", subscription(0, "t")).get();
        assertEquals(3, follower.join.generation());
        assertEquals(restarted.get().join.memberId(), follower.join.leaderId()); // it keeps this role
        assertEquals(2, restarted.get().join.members().size());
    }

    @Test
    void programThatRestartsWhileOthersJoinDoesNotDisturbThem() throws Exception {
        Named[] both = stableNamedPair();
        Future<JoinResult> newcomer = join("", LONG, LONG, subscription(0, "t"));
        while (heartbeat(both[0]) != ErrorCode.REBALANCE_IN_PROGRESS) {
            Thread.sleep(5);
        }
        Future<Named> waiting = joinNamed(both[0].join.memberId(), "one", subscription(0, "t"));
        Thread.sleep(50);
        Future<Named> restarted = joinNamed("", "one", subscription(0, "t"));
        assertEquals(ErrorCode.FENCED_INSTANCE_ID, waiting.get(5, TimeUnit.SECONDS).join.error());
        assertFalse(newcomer.isDone()); // the second member is still missing
        Named second = joinNamed(both[1].join.memberId(), "two", subscription(0, "t")).get(5, TimeUnit.SECONDS);
        assertEquals(second.join.generation(), newcomer.get(5, TimeUnit.SECONDS).generation());
        assertEquals(3, restarted.get(5, TimeUnit.SECONDS).join.members().size());
    }

    @Test
    void silentMemberWithAFixedNameIsRemovedToo() throws Exception {
        JoinResult first = group.join("", "one", "c", true, 300, LONG, "consumer", range());
        assertEquals(ErrorCode.NONE, first.error()); // no second request is necessary
        group.sync(1, first.memberId(), "one", Map.of());
        Thread.sleep(400);
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, group.heartbeat(1, first.memberId(), "one"));
        // Generation 2 was the empty group.
        assertEquals(3, joinNamed("", "one", range()).get().join.generation());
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
                    JoinResult joined = group.join(id, null, "c", false, 150, 200, "consumer", range());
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
                    SyncResult synced = group.sync(joined.generation(), id, null, assignments);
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
                        error = group.heartbeat(joined.generation(), id, null);
                    }
                    if (error == ErrorCode.NONE && random.nextInt(3) == 0) {
                        if (random.nextBoolean()) {
                            group.leave(id, null);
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

    private record Named(String name, JoinResult join) {
    }

    /** Like {@link #stablePair}, with the fixed names "one" and "two". */
    private Named[] stableNamedPair() throws Exception {
        Named first = joinNamed("", "one", subscription(0, "t")).get();
        sync(first);
        Future<Named> secondJoin = joinNamed("", "two", subscription(0, "t"));
        while (heartbeat(first) != ErrorCode.REBALANCE_IN_PROGRESS) {
            Thread.sleep(5);
        }
        Named leader = joinNamed(first.join.memberId(), "one", subscription(0, "t")).get();
        Named follower = secondJoin.get();
        assertEquals(List.of("one", "two"),
                leader.join.members().stream().map(Group.MemberMetadata::instanceId).toList());
        group.sync(leader.join.generation(), leader.join.memberId(), "one",
                Map.of(leader.join.memberId(), new byte[] {1}, follower.join.memberId(), new byte[] {2}));
        return new Named[] {leader, follower};
    }

    private Future<Named> joinNamed(String memberId, String name, List<Protocol> protocols) {
        return executor.submit(() -> new Named(name,
                group.join(memberId, name, "c", true, LONG, LONG, "consumer", protocols)));
    }

    private SyncResult sync(Named member) throws InterruptedException {
        return group.sync(member.join.generation(), member.join.memberId(), member.name, Map.of());
    }

    private ErrorCode heartbeat(Named member) {
        return group.heartbeat(member.join.generation(), member.join.memberId(), member.name);
    }

    /** Written like real consumers do: version 1, the topics, and then data that is different every time. */
    private static List<Protocol> subscription(int different, String... topics) {
        ByteBuffer metadata = ByteBuffer.allocate(100).putShort((short) 1).putInt(topics.length);
        for (String topic : topics) {
            metadata.putShort((short) topic.length()).put(topic.getBytes(StandardCharsets.UTF_8));
        }
        return List.of(new Protocol("range", metadata.putInt(different).array()));
    }

    private void awaitHeartbeat(JoinResult member, ErrorCode expected) throws InterruptedException {
        while (group.heartbeat(member.generation(), member.memberId(), null) != expected) {
            Thread.sleep(5);
        }
    }

    private Future<JoinResult> join(String memberId) {
        return join(memberId, LONG, LONG, range());
    }

    private Future<JoinResult> join(String memberId, int session, int rebalance, List<Protocol> protocols) {
        return executor.submit(() -> group.join(memberId, null, "c", false, session, rebalance, "consumer", protocols));
    }

    private Future<SyncResult> sync(JoinResult member, Map<String, byte[]> assignments) {
        return executor.submit(() -> group.sync(member.generation(), member.memberId(), null, assignments));
    }

    private static List<Protocol> range() {
        return List.of(new Protocol("range", new byte[] {1}));
    }

    private static List<String> ids(JoinResult result) {
        return result.members().stream().map(Group.MemberMetadata::memberId).toList();
    }
}
