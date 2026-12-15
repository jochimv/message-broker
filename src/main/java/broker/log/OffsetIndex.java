package broker.log;

import java.util.Arrays;

/**
 * Maps some offsets of a segment to their file position, about one per {@link #INTERVAL_BYTES} of log. It only
 * shortens the search. It lives in memory, because opening a log checks every batch and rebuilds it on the way.
 *
 * <p>One thread adds entries while others look them up.
 */
final class OffsetIndex {
    static final int INTERVAL_BYTES = 4096;

    /** An immutable view for readers. The arrays may already hold newer entries after {@code count}. */
    private record Entries(long[] offsets, long[] positions, int count) {
    }

    private volatile Entries entries = new Entries(new long[16], new long[16], 0);

    /** Adds the batch unless the last entry is still close. Offsets and positions must grow. */
    void add(long baseOffset, long position) {
        Entries current = entries;
        int count = current.count;
        long lastPosition = count == 0 ? 0 : current.positions[count - 1];
        if (position - lastPosition < INTERVAL_BYTES) {
            return;
        }
        long[] offsets = current.offsets;
        long[] positions = current.positions;
        if (count == offsets.length) {
            offsets = Arrays.copyOf(offsets, count * 2);
            positions = Arrays.copyOf(positions, count * 2);
        }
        offsets[count] = baseOffset;
        positions[count] = position;
        entries = new Entries(offsets, positions, count + 1);
    }

    /** Returns the position of a batch that starts at or before the offset. */
    long floorPosition(long offset) {
        Entries current = entries;
        int found = Arrays.binarySearch(current.offsets, 0, current.count, offset);
        int index = found >= 0 ? found : -found - 2;
        return index < 0 ? 0 : current.positions[index];
    }
}
