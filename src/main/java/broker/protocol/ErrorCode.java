package broker.protocol;

/** Error codes from the protocol documentation. */
public enum ErrorCode {
    NONE(0),
    OFFSET_OUT_OF_RANGE(1),
    CORRUPT_MESSAGE(2),
    UNKNOWN_TOPIC_OR_PARTITION(3),
    INVALID_TOPIC(17),
    INVALID_REQUIRED_ACKS(21),
    UNSUPPORTED_VERSION(35),
    TOPIC_ALREADY_EXISTS(36),
    INVALID_PARTITIONS(37),
    INVALID_REPLICATION_FACTOR(38),
    INVALID_REPLICA_ASSIGNMENT(39),
    INVALID_CONFIG(40),
    UNSUPPORTED_FOR_MESSAGE_FORMAT(43),
    STORAGE_ERROR(56),
    FETCH_SESSION_ID_NOT_FOUND(70);

    private final short code;

    ErrorCode(int code) {
        this.code = (short) code;
    }

    public short code() {
        return code;
    }
}
