package broker.protocol;

/** Error codes from the protocol documentation. */
public enum ErrorCode {
    NONE(0),
    UNSUPPORTED_VERSION(35);

    private final short code;

    ErrorCode(int code) {
        this.code = (short) code;
    }

    public short code() {
        return code;
    }
}
