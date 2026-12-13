package broker.log;

/** The requested offset is before the start or after the end of the log. */
public class OffsetOutOfRangeException extends Exception {
    private static final long serialVersionUID = 1L;

    public OffsetOutOfRangeException(long offset, long startOffset, long endOffset) {
        super("Offset " + offset + " is outside " + startOffset + ".." + endOffset);
    }
}
