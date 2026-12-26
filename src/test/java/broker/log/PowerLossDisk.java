package broker.log;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.AsynchronousCloseException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.file.Files;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Remembers what every file contained when it was last flushed. A simulated power loss brings that content back.
 * Unflushed bytes after it may be lost, partly there, or garbage, as on a real disk.
 */
final class PowerLossDisk implements FileOpener {
    private final Map<Path, byte[]> flushed = new HashMap<>();
    private final AtomicReference<Runnable> duringNextFlush = new AtomicReference<>();
    private final AtomicReference<Error> nextWriteFailure = new AtomicReference<>();
    private final Map<Path, Long> latestFlush = new HashMap<>();
    private final int flushMillis;
    private long flushes;

    @Override
    public synchronized FileChannel open(Path file, OpenOption... options) throws IOException {
        FileChannel channel = FileChannel.open(file, options);
        flushed.putIfAbsent(file, Files.readAllBytes(file));
        return new TrackingChannel(file, channel);
    }

    PowerLossDisk() {
        this(0);
    }

    /** @param flushMillis makes flushing slow, so that others do something meanwhile */
    PowerLossDisk(int flushMillis) {
        this.flushMillis = flushMillis;
    }

    /** Runs this in the middle of the next flush. */
    void duringNextFlush(Runnable action) {
        duringNextFlush.set(action);
    }

    /** The next write stores one half and then fails like this. */
    void failNextWrite(Error failure) {
        nextWriteFailure.set(failure);
    }

    private void flush(Path file, FileChannel channel) throws IOException {
        byte[] content;
        long number;
        synchronized (this) {
            content = Files.readAllBytes(file); // what is written after this is not safe
            number = ++flushes;
        }
        try {
            Thread.sleep(flushMillis);
        } catch (InterruptedException e) {
            throw new IOException(e);
        }
        Runnable action = duringNextFlush.getAndSet(null);
        if (action != null) {
            action.run();
        }
        if (!channel.isOpen()) {
            throw new AsynchronousCloseException(); // like a real channel that is closed meanwhile
        }
        synchronized (this) { // not earlier: a flush only counts when it is finished
            if (latestFlush.getOrDefault(file, 0L) < number) {
                latestFlush.put(file, number);
                flushed.put(file, content);
            }
        }
    }

    /** Call this after closing the log. */
    synchronized void losePower(Random random) throws IOException {
        copyAfterPowerLoss(random, null);
        flushed.clear();
    }

    /**
     * Writes what a power loss at this moment would leave behind. The log can be in use.
     *
     * @param target the directory for the files, or null to replace the originals
     */
    synchronized void copyAfterPowerLoss(Random random, Path target) throws IOException {
        for (Map.Entry<Path, byte[]> entry : flushed.entrySet()) {
            byte[] safe = entry.getValue();
            byte[] written = Files.readAllBytes(entry.getKey());
            byte[] unflushed = written.length > safe.length
                    ? Arrays.copyOfRange(written, safe.length, written.length) : new byte[0];
            byte[] survived = Arrays.copyOf(unflushed, random.nextInt(unflushed.length + 1));
            if (survived.length > 0 && random.nextBoolean()) {
                survived[random.nextInt(survived.length)] ^= 0x55;
            }
            Path file = target == null ? entry.getKey() : target.resolve(entry.getKey().getFileName());
            Files.write(file, TestBatches.join(safe, survived));
        }
    }

    private final class TrackingChannel extends FileChannel {
        private final Path file;
        private final FileChannel real;

        TrackingChannel(Path file, FileChannel real) {
            this.file = file;
            this.real = real;
        }

        @Override
        public void force(boolean metaData) throws IOException {
            flush(file, this);
        }

        @Override
        public int read(ByteBuffer target, long position) throws IOException {
            return real.read(target, position);
        }

        @Override
        public int write(ByteBuffer source, long position) throws IOException {
            Error failure = nextWriteFailure.getAndSet(null);
            if (failure != null) {
                real.write(source.slice(source.position(), source.remaining() / 2), position);
                throw failure;
            }
            return real.write(source, position);
        }

        @Override
        public long size() throws IOException {
            return real.size();
        }

        @Override
        public FileChannel truncate(long size) throws IOException {
            real.truncate(size);
            return this;
        }

        @Override
        protected void implCloseChannel() throws IOException {
            real.close();
        }

        // The log does not use the rest.

        @Override
        public int read(ByteBuffer target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long read(ByteBuffer[] targets, int offset, int length) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int write(ByteBuffer source) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long write(ByteBuffer[] sources, int offset, int length) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long position() {
            throw new UnsupportedOperationException();
        }

        @Override
        public FileChannel position(long newPosition) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long transferTo(long position, long count, WritableByteChannel target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long transferFrom(ReadableByteChannel source, long position, long count) {
            throw new UnsupportedOperationException();
        }

        @Override
        public MappedByteBuffer map(MapMode mode, long position, long size) {
            throw new UnsupportedOperationException();
        }

        @Override
        public FileLock lock(long position, long size, boolean shared) {
            throw new UnsupportedOperationException();
        }

        @Override
        public FileLock tryLock(long position, long size, boolean shared) {
            throw new UnsupportedOperationException();
        }
    }
}
