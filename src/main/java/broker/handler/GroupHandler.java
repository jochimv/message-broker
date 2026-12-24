package broker.handler;

import broker.group.Group;
import broker.group.Group.JoinResult;
import broker.group.Group.Protocol;
import broker.group.Group.SyncResult;
import broker.group.GroupCoordinator;
import broker.protocol.ErrorCode;
import broker.protocol.ErrorOnlyResponse;
import broker.protocol.FindCoordinatorRequest;
import broker.protocol.FindCoordinatorResponse;
import broker.protocol.HeartbeatRequest;
import broker.protocol.JoinGroupRequest;
import broker.protocol.JoinGroupResponse;
import broker.protocol.LeaveGroupRequest;
import broker.protocol.LeaveGroupResponse;
import broker.protocol.SyncGroupRequest;
import broker.protocol.SyncGroupResponse;
import java.util.List;

/** Lets consumers form groups. */
public final class GroupHandler {
    private static final int MIN_SESSION_MILLIS = 1000;
    private static final int MAX_SESSION_MILLIS = 30 * 60 * 1000;
    private static final int MAX_CLIENT_ID_IN_MEMBER_ID = 200;

    private final BrokerIdentity identity;
    private final GroupCoordinator groups;

    public GroupHandler(BrokerIdentity identity, GroupCoordinator groups) {
        this.identity = identity;
        this.groups = groups;
    }

    /** This broker manages every group and transaction. */
    public FindCoordinatorResponse findCoordinator(FindCoordinatorRequest request) {
        if (request.keyType() != FindCoordinatorRequest.GROUP
                && request.keyType() != FindCoordinatorRequest.TRANSACTION) {
            return new FindCoordinatorResponse(ErrorCode.INVALID_REQUEST, "Unknown type", -1, "", -1);
        }
        return new FindCoordinatorResponse(ErrorCode.NONE, null, identity.id(), identity.host(), identity.port());
    }

    /**
     * Waits until all members have joined.
     *
     * @param reserveId whether the client knows that a new member has to join twice, see {@link Group#join}
     */
    public JoinGroupResponse join(JoinGroupRequest request, String clientId, boolean reserveId) {
        if (request.groupId().isEmpty()) {
            return JoinGroupResponse.failed(ErrorCode.INVALID_GROUP_ID, request.memberId());
        }
        if (request.sessionTimeoutMillis() < MIN_SESSION_MILLIS
                || request.sessionTimeoutMillis() > MAX_SESSION_MILLIS) {
            return JoinGroupResponse.failed(ErrorCode.INVALID_SESSION_TIMEOUT, request.memberId());
        }
        String name = clientId == null || clientId.isEmpty() ? "member" : clientId;
        String idPrefix = name.substring(0, Math.min(name.length(), MAX_CLIENT_ID_IN_MEMBER_ID));
        int rebalanceMillis = Math.clamp(request.rebalanceTimeoutMillis(), 0, MAX_SESSION_MILLIS);
        try {
            List<Protocol> protocols =
                    request.protocols().stream().map(p -> new Protocol(p.name(), p.metadata())).toList();
            JoinResult result = groups.use(request.groupId(), group -> group.join(request.memberId(),
                    request.instanceId(), idPrefix, reserveId, request.sessionTimeoutMillis(), rebalanceMillis,
                    request.protocolType(), protocols));
            return new JoinGroupResponse(result.error(), result.generation(), result.protocol(), result.leaderId(),
                    result.memberId(), result.members().stream()
                            .map(member -> new JoinGroupResponse.Member(member.memberId(), member.instanceId(),
                                    member.metadata()))
                            .toList());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return JoinGroupResponse.failed(ErrorCode.REBALANCE_IN_PROGRESS, request.memberId());
        }
    }

    /** Waits until the leader has divided the partitions. */
    public SyncGroupResponse sync(SyncGroupRequest request) {
        Group group = groups.find(request.groupId());
        if (group == null) {
            return SyncGroupResponse.failed(ErrorCode.UNKNOWN_MEMBER_ID);
        }
        try {
            SyncResult result = group.sync(request.generation(), request.memberId(), request.instanceId(),
                    request.assignments());
            return new SyncGroupResponse(result.error(), result.assignment());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return SyncGroupResponse.failed(ErrorCode.REBALANCE_IN_PROGRESS);
        }
    }

    public ErrorOnlyResponse heartbeat(HeartbeatRequest request) {
        Group group = groups.find(request.groupId());
        return new ErrorOnlyResponse(group == null ? ErrorCode.UNKNOWN_MEMBER_ID
                : group.heartbeat(request.generation(), request.memberId(), request.instanceId()));
    }

    public LeaveGroupResponse leave(LeaveGroupRequest request) {
        Group group = groups.find(request.groupId());
        return new LeaveGroupResponse(request.members().stream()
                .map(member -> new LeaveGroupResponse.Result(member, group == null ? ErrorCode.UNKNOWN_MEMBER_ID
                        : group.leave(member.memberId(), member.instanceId())))
                .toList());
    }
}
