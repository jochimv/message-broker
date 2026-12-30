package broker.protocol;

/** The request types this broker implements. Everything listed here is advertised to clients. */
public enum ApiKey {
    PRODUCE(0, 3, 8),
    FETCH(1, 4, 11),
    LIST_OFFSETS(2, 1, 5),
    METADATA(3, 1, 8),
    OFFSET_COMMIT(8, 2, 7),
    OFFSET_FETCH(9, 1, 5),
    FIND_COORDINATOR(10, 0, 2),
    JOIN_GROUP(11, 0, 5),
    HEARTBEAT(12, 0, 3),
    LEAVE_GROUP(13, 0, 3),
    SYNC_GROUP(14, 0, 3),
    DESCRIBE_GROUPS(15, 0, 4),
    LIST_GROUPS(16, 0, 2),
    /** The older version 0 continues without request headers, which is not supported. */
    SASL_HANDSHAKE(17, 1, 1),
    API_VERSIONS(18, 0, 3, 3),
    CREATE_TOPICS(19, 2, 4),
    DELETE_TOPICS(20, 1, 3),
    DELETE_RECORDS(21, 0, 1),
    INIT_PRODUCER_ID(22, 0, 1),
    ADD_PARTITIONS_TO_TXN(24, 0, 2),
    ADD_OFFSETS_TO_TXN(25, 0, 2),
    END_TXN(26, 0, 2),
    TXN_OFFSET_COMMIT(28, 0, 3, 3),
    DESCRIBE_CONFIGS(32, 1, 3),
    DESCRIBE_LOG_DIRS(35, 2, 4, 2),
    SASL_AUTHENTICATE(36, 0, 1),
    CREATE_PARTITIONS(37, 0, 1),
    DELETE_GROUPS(42, 0, 1),
    INCREMENTAL_ALTER_CONFIGS(44, 0, 0),
    OFFSET_DELETE(47, 0, 0),
    DESCRIBE_TRANSACTIONS(65, 0, 0, 0),
    LIST_TRANSACTIONS(66, 0, 1, 0);

    private static final int NEVER_FLEXIBLE = Short.MAX_VALUE;

    private final short id;
    private final short minVersion;
    private final short maxVersion;
    private final short firstFlexibleVersion;

    ApiKey(int id, int minVersion, int maxVersion, int firstFlexibleVersion) {
        this.id = (short) id;
        this.minVersion = (short) minVersion;
        this.maxVersion = (short) maxVersion;
        this.firstFlexibleVersion = (short) firstFlexibleVersion;
    }

    ApiKey(int id, int minVersion, int maxVersion) {
        this(id, minVersion, maxVersion, NEVER_FLEXIBLE);
    }

    /** Returns the request type, or null if this broker does not implement it. */
    public static ApiKey forId(short id) {
        for (ApiKey key : values()) {
            if (key.id == id) {
                return key;
            }
        }
        return null;
    }

    public short id() {
        return id;
    }

    public short minVersion() {
        return minVersion;
    }

    public short maxVersion() {
        return maxVersion;
    }

    public boolean supports(short version) {
        return version >= minVersion && version <= maxVersion;
    }

    /** Flexible versions use compact strings and arrays, and end structures with tagged fields. */
    public boolean isFlexible(short version) {
        return version >= firstFlexibleVersion;
    }
}
