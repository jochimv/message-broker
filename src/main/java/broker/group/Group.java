package broker.group;

import broker.protocol.ErrorCode;
import broker.util.MemoryLimit;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiPredicate;

/**
 * One consumer group. Its members divide the partitions among themselves; this class only makes sure that they
 * agree on who takes part:
 *
 * <ol>
 *   <li>JOINING: somebody joined, left or disappeared. All members have to join again. The first one becomes the
 *       leader and learns who else is there.
 *   <li>SYNCING: the leader decides who gets which partitions, and the others wait for its answer.
 *   <li>STABLE: everybody works, and shows with heartbeats that they are still alive.
 * </ol>
 *
 * <p>Every round gets a new generation number, so requests from an earlier round are recognised. There is no
 * background thread: each request first removes the members whose time is up, and requests that wait wake up when
 * the next time limit passes.
 *
 * <p>A member can have a fixed name, called instance ID. When a program with such a name starts again, it takes the
 * place of its predecessor and gets the same partitions, and the others do not notice.
 */
public final class Group {
    private enum State {
        EMPTY("Empty"), JOINING("PreparingRebalance"), SYNCING("CompletingRebalance"), STABLE("Stable");

        /** The name that clients know. */
        private final String publicName;

        State(String publicName) {
            this.publicName = publicName;
        }
    }

    /** @param protocol empty while the members have not agreed on one */
    public record Description(String state, String protocolType, String protocol, List<MemberDescription> members) {
        public static final Description EMPTY = new Description(State.EMPTY.publicName, "", "", List.of());
    }

    /** @param instanceId the fixed name of the member, or null */
    public record MemberDescription(String id, String instanceId, String clientId, byte[] metadata, byte[] assignment) {
    }

    /** A way to divide partitions that a member supports, with data that only the members understand. */
    public record Protocol(String name, byte[] metadata) {
    }

    /** @param instanceId the fixed name of the member, or null */
    public record MemberMetadata(String memberId, String instanceId, byte[] metadata) {
    }

    /** @param members everybody in the group for the leader, and nobody for the others */
    public record JoinResult(ErrorCode error, int generation, String protocol, String leaderId, String memberId,
            List<MemberMetadata> members) {

        static JoinResult failed(ErrorCode error, String memberId) {
            return new JoinResult(error, -1, "", "", memberId, List.of());
        }
    }

    public record SyncResult(ErrorCode error, byte[] assignment) {

        static SyncResult failed(ErrorCode error) {
            return new SyncResult(error, new byte[0]);
        }
    }

    public interface TopicsAction {
        void run(Set<String> topics) throws IOException;
    }

    public interface CommitAction {
        void run() throws IOException;
    }

    /** A new member has to join with its reserved ID within this time. */
    private static final long RESERVED_NANOS = TimeUnit.SECONDS.toNanos(30);
    /** About how much memory these need, besides the data from the client. */
    private static final int GROUP_BYTES = 1000;
    private static final int MEMBER_BYTES = 1000;
    private static final int PROTOCOL_BYTES = 100;
    private static final int RESERVED_ID_BYTES = 500;

    private static final class Member {
        private final String id;
        private final String instanceId; // null without a fixed name
        private final String clientId;
        private long sessionNanos;
        private long rebalanceNanos;
        private List<Protocol> protocols;
        /** The member is removed at this time unless it sends something or waits for an answer. */
        private long sessionDeadline;
        /** Whether it joined the current round. Only used while JOINING. */
        private boolean joined;
        private JoinResult joinResult;
        private int syncRequestsWaiting;
        private byte[] assignment = new byte[0];

        Member(String id, String instanceId, String clientId) {
            this.id = id;
            this.instanceId = instanceId;
            this.clientId = clientId;
        }

        void update(long newSessionNanos, int rebalanceTimeoutMillis, List<Protocol> newProtocols, long now) {
            sessionNanos = newSessionNanos;
            rebalanceNanos = TimeUnit.MILLISECONDS.toNanos(rebalanceTimeoutMillis);
            protocols = newProtocols;
            touch(now);
        }

        long bytes() {
            return MEMBER_BYTES + id.length() + clientId.length() + (instanceId == null ? 0 : instanceId.length())
                    + sizeOf(protocols) + assignment.length;
        }

        void touch(long now) {
            sessionDeadline = now + sessionNanos;
        }

        byte[] metadataFor(String protocolName) {
            for (Protocol protocol : protocols) {
                if (protocol.name().equals(protocolName)) {
                    return protocol.metadata();
                }
            }
            throw new IllegalStateException("Member does not support " + protocolName);
        }

        boolean supports(String protocolName) {
            return protocols.stream().anyMatch(protocol -> protocol.name().equals(protocolName));
        }

        boolean hasSameProtocols(List<Protocol> others) {
            return hasSameProtocols(others, Arrays::equals);
        }

        /** Whether the leader would probably give it the same partitions as with the other protocols. */
        boolean hasSameNeeds(List<Protocol> others) {
            return hasSameProtocols(others, (metadata, other) -> Arrays.equals(metadata, other)
                    || ConsumerSubscription.hasSameTopics(metadata, other));
        }

        private boolean hasSameProtocols(List<Protocol> others, BiPredicate<byte[], byte[]> sameMetadata) {
            if (protocols.size() != others.size()) {
                return false;
            }
            for (int i = 0; i < others.size(); i++) {
                if (!protocols.get(i).name().equals(others.get(i).name())
                        || !sameMetadata.test(protocols.get(i).metadata(), others.get(i).metadata())) {
                    return false;
                }
            }
            return true;
        }
    }

    private final MemoryLimit memory;
    private final int nameLength;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition changed = lock.newCondition();
    // Everything below is guarded by the lock.
    private final Map<String, Member> members = new LinkedHashMap<>();
    /** Member IDs that were given out but not used yet, with the time they expire. The oldest comes first. */
    private final Map<String, Long> reservedIds = new LinkedHashMap<>();
    private State state = State.EMPTY;
    private int generation;
    private String protocolType = "";
    private String protocolName = "";
    private String leaderId = "";
    private long rebalanceDeadline;
    private long countedBytes;

    Group(String name, MemoryLimit memory) {
        this.nameLength = name.length();
        this.memory = memory;
    }

    private void unlock() {
        countMemory();
        lock.unlock();
    }

    private void countMemory() {
        long bytes = (long) reservedIds.size() * RESERVED_ID_BYTES;
        for (Member member : members.values()) {
            bytes += member.bytes();
        }
        bytes += bytes == 0 ? 0 : GROUP_BYTES + nameLength;
        if (bytes != countedBytes) {
            memory.change(bytes - countedBytes);
            countedBytes = bytes;
        }
    }

    private static long sizeOf(List<Protocol> protocols) {
        return protocols.stream().mapToLong(protocol -> PROTOCOL_BYTES + protocol.metadata().length).sum();
    }

    private boolean hasRoomFor(Member known, List<Protocol> protocols) {
        long more = sizeOf(protocols) - (known == null ? -MEMBER_BYTES : sizeOf(known.protocols));
        return memory.hasRoom(more, known == null);
    }

    /**
     * Joins the group and waits until the round is complete.
     *
     * @param memberId empty for a new member, and for a program with a fixed name that starts again
     * @param instanceId the fixed name of the member, or null
     * @param reserveId whether a new member first only gets an ID and has to join again with it. That way a client
     *     that lost the connection does not leave an unknown member behind.
     */
    public JoinResult join(String memberId, String instanceId, String clientId, boolean reserveId,
            int sessionTimeoutMillis, int rebalanceTimeoutMillis, String type, List<Protocol> protocols)
            throws InterruptedException {
        lock.lock();
        try {
            long now = System.nanoTime();
            removeExpired(now);
            long sessionNanos = TimeUnit.MILLISECONDS.toNanos(sessionTimeoutMillis);
            String id = memberId;
            Member predecessor = null;
            if (!hasRoomFor(id.isEmpty() ? findInstance(instanceId) : members.get(id), protocols)) {
                return JoinResult.failed(ErrorCode.COORDINATOR_NOT_AVAILABLE, id); // clients try again
            }
            if (id.isEmpty()) {
                id = clientId + "-" + UUID.randomUUID();
                predecessor = findInstance(instanceId);
                if (reserveId && instanceId == null) {
                    reservedIds.put(id, now + RESERVED_NANOS);
                    return JoinResult.failed(ErrorCode.MEMBER_ID_REQUIRED, id);
                }
            } else if (instanceId != null || reservedIds.remove(id) == null) {
                ErrorCode error = checkIdentity(id, instanceId);
                if (error != ErrorCode.NONE) {
                    return JoinResult.failed(error, id);
                }
            }
            if (!fitsTheOthers(predecessor == null ? id : predecessor.id, type, protocols)) {
                return JoinResult.failed(ErrorCode.INCONSISTENT_GROUP_PROTOCOL, id);
            }
            if (predecessor != null) {
                String knownLeaderId = leaderId;
                replace(predecessor, id, clientId).update(sessionNanos, rebalanceTimeoutMillis, protocols, now);
                if (state == State.STABLE && predecessor.hasSameNeeds(protocols)) {
                    // If it was the leader, it learns the old ID. So it does not divide the partitions again.
                    return new JoinResult(ErrorCode.NONE, generation, protocolName, knownLeaderId, id, List.of());
                }
                if (state != State.JOINING) {
                    startRound(now);
                }
            }

            Member member = members.get(id);
            boolean roundIsComplete = state == State.SYNCING || state == State.STABLE;
            boolean leaderWantsNewRound = state == State.STABLE && id.equals(leaderId);
            if (member != null && roundIsComplete && !leaderWantsNewRound && member.hasSameProtocols(protocols)) {
                member.touch(now);
                return resultFor(member); // the earlier answer probably got lost
            }
            if (member == null) {
                member = new Member(id, instanceId, clientId);
                members.put(id, member);
            }
            member.update(sessionNanos, rebalanceTimeoutMillis, protocols, now);
            protocolType = type;
            if (state != State.JOINING) {
                startRound(now);
            }
            member.joined = true;
            member.joinResult = null;
            completeRoundIfAllJoined(now);
            while (member.joinResult == null) {
                waitForChangeOrDeadline();
            }
            return member.joinResult;
        } finally {
            unlock();
        }
    }

    /**
     * Returns the partitions of this member. The leader passes the partitions of everybody; the others wait for it.
     */
    public SyncResult sync(int memberGeneration, String memberId, String instanceId,
            Map<String, byte[]> assignments) throws InterruptedException {
        lock.lock();
        try {
            long now = System.nanoTime();
            removeExpired(now);
            ErrorCode error = check(memberGeneration, memberId, instanceId);
            if (error != ErrorCode.NONE) {
                return SyncResult.failed(error);
            }
            Member member = members.get(memberId);
            member.touch(now);
            if (state == State.SYNCING && memberId.equals(leaderId)) {
                if (!memory.hasRoom(assignments.values().stream().mapToLong(bytes -> bytes.length).sum(), false)) {
                    return SyncResult.failed(ErrorCode.COORDINATOR_NOT_AVAILABLE);
                }
                for (Member each : members.values()) {
                    each.assignment = assignments.getOrDefault(each.id, new byte[0]);
                    each.touch(now);
                }
                state = State.STABLE;
                changed.signalAll();
            }
            member.syncRequestsWaiting++;
            try {
                while (state == State.SYNCING && generation == memberGeneration && members.get(memberId) == member) {
                    waitForChangeOrDeadline();
                }
            } finally {
                member.syncRequestsWaiting--;
                member.touch(System.nanoTime());
            }
            if (checkIdentity(memberId, instanceId) == ErrorCode.FENCED_INSTANCE_ID) {
                return SyncResult.failed(ErrorCode.FENCED_INSTANCE_ID);
            }
            if (state != State.STABLE || generation != memberGeneration || members.get(memberId) != member) {
                return SyncResult.failed(ErrorCode.REBALANCE_IN_PROGRESS);
            }
            return new SyncResult(ErrorCode.NONE, member.assignment);
        } finally {
            unlock();
        }
    }

    /** Shows that the member is alive, and tells it when it has to join again. */
    public ErrorCode heartbeat(int memberGeneration, String memberId, String instanceId) {
        lock.lock();
        try {
            long now = System.nanoTime();
            removeExpired(now);
            Member member = members.get(memberId);
            if (member != null) {
                member.touch(now);
            }
            return check(memberGeneration, memberId, instanceId);
        } finally {
            unlock();
        }
    }

    /** @param memberId can be empty for a member with a fixed name, so that others can remove it */
    public ErrorCode leave(String memberId, String instanceId) {
        lock.lock();
        try {
            long now = System.nanoTime();
            removeExpired(now);
            if (reservedIds.remove(memberId) != null) {
                return ErrorCode.NONE;
            }
            Member named = findInstance(instanceId);
            String id = memberId.isEmpty() && named != null ? named.id : memberId;
            ErrorCode error = checkIdentity(id, instanceId);
            if (error != ErrorCode.NONE) {
                return error;
            }
            remove(id, now);
            return ErrorCode.NONE;
        } finally {
            unlock();
        }
    }

    /**
     * Runs the action if this member may commit offsets now. A member that was replaced must not overwrite the
     * offsets of its successor. While others are joining, members can still commit what they have finished.
     *
     * @param memberGeneration negative, with an empty member ID, for a consumer that does not take part in groups
     */
    public ErrorCode commit(int memberGeneration, String memberId, String instanceId, CommitAction action)
            throws IOException {
        lock.lock();
        try {
            long now = System.nanoTime();
            removeExpired(now);
            if (memberGeneration < 0 && memberId.isEmpty()) {
                if (!members.isEmpty()) {
                    return ErrorCode.UNKNOWN_MEMBER_ID;
                }
            } else {
                ErrorCode error = check(memberGeneration, memberId, instanceId);
                boolean lastChance = error == ErrorCode.REBALANCE_IN_PROGRESS;
                if (error != ErrorCode.NONE && !lastChance) {
                    return error;
                }
                if (state == State.SYNCING) {
                    return ErrorCode.REBALANCE_IN_PROGRESS;
                }
                members.get(memberId).touch(now);
            }
            action.run();
            return ErrorCode.NONE;
        } finally {
            unlock();
        }
    }

    /** Runs the action if the group has no members. Nobody can join or commit meanwhile. */
    public ErrorCode ifEmpty(CommitAction action) throws IOException {
        lock.lock();
        try {
            removeExpired(System.nanoTime());
            if (!members.isEmpty()) {
                return ErrorCode.NON_EMPTY_GROUP;
            }
            action.run();
            return ErrorCode.NONE;
        } finally {
            unlock();
        }
    }

    /**
     * Runs the action with the topics that the members read. Nobody can join, leave or commit meanwhile.
     *
     * @return an error if there are members that do not say what they read
     */
    public ErrorCode withTopics(TopicsAction action) throws IOException {
        lock.lock();
        try {
            removeExpired(System.nanoTime());
            Set<String> topics = new HashSet<>();
            for (Member member : members.values()) {
                for (Protocol protocol : member.protocols) {
                    Set<String> wanted = ConsumerSubscription.readTopics(protocol.metadata());
                    if (wanted == null) {
                        return ErrorCode.NON_EMPTY_GROUP;
                    }
                    topics.addAll(wanted);
                }
            }
            action.run(topics);
            return ErrorCode.NONE;
        } finally {
            unlock();
        }
    }

    /** Whether nothing would be lost if this object was thrown away. */
    boolean isUnused() {
        lock.lock();
        try {
            removeExpired(System.nanoTime());
            return members.isEmpty() && reservedIds.isEmpty();
        } finally {
            unlock();
        }
    }

    public Description describe() {
        lock.lock();
        try {
            removeExpired(System.nanoTime());
            boolean agreed = state == State.SYNCING || state == State.STABLE;
            return new Description(state.publicName, protocolType, agreed ? protocolName : "", members.values().stream()
                    .map(member -> new MemberDescription(member.id, member.instanceId, member.clientId,
                            agreed ? member.metadataFor(protocolName) : new byte[0], member.assignment))
                    .toList());
        } finally {
            unlock();
        }
    }

    /** Returns the member with this fixed name, or null. */
    private Member findInstance(String instanceId) {
        return instanceId == null ? null : members.values().stream()
                .filter(member -> instanceId.equals(member.instanceId)).findFirst().orElse(null);
    }

    /** A program that was replaced by another one with the same fixed name learns that it has to stop. */
    private ErrorCode checkIdentity(String memberId, String instanceId) {
        if (instanceId == null) {
            return members.containsKey(memberId) ? ErrorCode.NONE : ErrorCode.UNKNOWN_MEMBER_ID;
        }
        Member named = findInstance(instanceId);
        if (named == null) {
            return ErrorCode.UNKNOWN_MEMBER_ID;
        }
        return named.id.equals(memberId) ? ErrorCode.NONE : ErrorCode.FENCED_INSTANCE_ID;
    }

    /** The successor keeps the assignment, and the place of the leader. */
    private Member replace(Member predecessor, String id, String clientId) {
        members.remove(predecessor.id);
        predecessor.joinResult = JoinResult.failed(ErrorCode.FENCED_INSTANCE_ID, predecessor.id); // if it waits
        Member successor = new Member(id, predecessor.instanceId, clientId);
        successor.assignment = predecessor.assignment;
        members.put(id, successor);
        if (leaderId.equals(predecessor.id)) {
            leaderId = id;
        }
        changed.signalAll();
        return successor;
    }

    private ErrorCode check(int memberGeneration, String memberId, String instanceId) {
        ErrorCode identity = checkIdentity(memberId, instanceId);
        if (identity != ErrorCode.NONE) {
            return identity;
        }
        if (memberGeneration != generation) {
            return ErrorCode.ILLEGAL_GENERATION;
        }
        return state == State.JOINING ? ErrorCode.REBALANCE_IN_PROGRESS : ErrorCode.NONE;
    }

    /** All members must have the same type and at least one common protocol. */
    private boolean fitsTheOthers(String id, String type, List<Protocol> protocols) {
        if (type.isEmpty() || protocols.isEmpty()) {
            return false;
        }
        List<Member> others = members.values().stream().filter(member -> !member.id.equals(id)).toList();
        return others.isEmpty() || type.equals(protocolType) && protocols.stream()
                .anyMatch(protocol -> others.stream().allMatch(member -> member.supports(protocol.name())));
    }

    private void startRound(long now) {
        state = State.JOINING;
        long longest = 0;
        for (Member member : members.values()) {
            member.joined = false;
            member.assignment = new byte[0];
            longest = Math.max(longest, member.rebalanceNanos);
        }
        rebalanceDeadline = now + longest;
        changed.signalAll();
    }

    private void completeRoundIfAllJoined(long now) {
        if (state == State.JOINING && members.values().stream().allMatch(member -> member.joined)) {
            completeRound(now);
        }
    }

    private void completeRound(long now) {
        generation++;
        changed.signalAll();
        if (members.isEmpty()) {
            state = State.EMPTY;
            return;
        }
        state = State.SYNCING;
        if (!members.containsKey(leaderId)) {
            leaderId = members.keySet().iterator().next();
        }
        protocolName = chooseProtocol();
        for (Member member : members.values()) {
            member.joined = false;
            member.touch(now);
            member.joinResult = resultFor(member);
        }
    }

    /** Every member votes for the first of its protocols that all support. */
    private String chooseProtocol() {
        Map<String, Integer> votes = new LinkedHashMap<>();
        for (Member member : members.values()) {
            for (Protocol protocol : member.protocols) {
                if (members.values().stream().allMatch(other -> other.supports(protocol.name()))) {
                    votes.merge(protocol.name(), 1, Integer::sum);
                    break;
                }
            }
        }
        return votes.entrySet().stream().max(Map.Entry.comparingByValue()).orElseThrow().getKey();
    }

    private JoinResult resultFor(Member member) {
        List<MemberMetadata> all = new ArrayList<>();
        if (member.id.equals(leaderId)) {
            for (Member each : members.values()) {
                all.add(new MemberMetadata(each.id, each.instanceId, each.metadataFor(protocolName)));
            }
        }
        return new JoinResult(ErrorCode.NONE, generation, protocolName, leaderId, member.id, all);
    }

    private void removeExpired(long now) {
        Iterator<Long> deadlines = reservedIds.values().iterator();
        while (deadlines.hasNext() && now - deadlines.next() >= 0) {
            deadlines.remove();
        }
        if (state == State.JOINING && now - rebalanceDeadline >= 0) {
            members.values().removeIf(member -> !member.joined);
            completeRound(now);
            return;
        }
        List<String> expired = members.values().stream()
                .filter(member -> !isWaiting(member) && now - member.sessionDeadline >= 0)
                .map(member -> member.id)
                .toList();
        for (String id : expired) {
            remove(id, now);
        }
    }

    /** A member that waits for our answer cannot send heartbeats. */
    private boolean isWaiting(Member member) {
        return state == State.JOINING && member.joined || member.syncRequestsWaiting > 0;
    }

    private void remove(String id, long now) {
        Member member = members.remove(id);
        member.joinResult = JoinResult.failed(ErrorCode.UNKNOWN_MEMBER_ID, id); // in case it is still waiting
        changed.signalAll();
        if (members.isEmpty()) {
            completeRound(now);
        } else if (state == State.JOINING) {
            completeRoundIfAllJoined(now);
        } else {
            startRound(now);
        }
    }

    private void waitForChangeOrDeadline() throws InterruptedException {
        countMemory(); // others get the lock while this one waits
        long now = System.nanoTime();
        long nanos = state == State.JOINING ? rebalanceDeadline - now : Long.MAX_VALUE;
        for (Member member : members.values()) {
            if (!isWaiting(member)) {
                nanos = Math.min(nanos, member.sessionDeadline - now);
            }
        }
        changed.awaitNanos(nanos);
        removeExpired(System.nanoTime());
    }
}
