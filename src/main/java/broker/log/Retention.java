package broker.log;

/**
 * Which old messages of a partition may be deleted. Whole files are deleted, and never the newest one.
 *
 * @param maxAgeMillis files are deleted when all their messages are older than this
 * @param maxBytes the oldest files are deleted while the others still have at least this size
 */
public record Retention(long maxAgeMillis, long maxBytes) {
    public static final long UNLIMITED = Long.MAX_VALUE;
    public static final Retention FOREVER = new Retention(UNLIMITED, UNLIMITED);
}
