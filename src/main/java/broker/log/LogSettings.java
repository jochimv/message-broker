package broker.log;

/**
 * @param maxSegmentBytes a new file starts when the current one would grow over this size
 * @param flushIntervalMillis 0 to flush every append before it is confirmed. Otherwise the log is flushed in the
 *     background this often, and a power loss may lose messages confirmed since the last time.
 */
public record LogSettings(long maxSegmentBytes, long flushIntervalMillis) {

    public static LogSettings flushAlways(long maxSegmentBytes) {
        return new LogSettings(maxSegmentBytes, 0);
    }

    public boolean flushesEveryAppend() {
        return flushIntervalMillis == 0;
    }
}
