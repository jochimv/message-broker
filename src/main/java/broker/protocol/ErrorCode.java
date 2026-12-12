package broker.protocol;

/** Error codes from the protocol documentation. */
public enum ErrorCode {
    NONE(0),
    UNKNOWN_TOPIC_OR_PARTITION(3),
    INVALID_TOPIC(17),
    UNSUPPORTED_VERSION(35),
    TOPIC_ALREADY_EXISTS(36),
    INVALID_PARTITIONS(37),
    INVALID_REPLICATION_FACTOR(38),
    INVALID_REPLICA_ASSIGNMENT(39),
    INVALID_CONFIG(40),
    STORAGE_ERROR(56);

    private final short code;

    ErrorCode(int code) {
        this.code = (short) code;
    }

    public short code() {
        return code;
    }
}
