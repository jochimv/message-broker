package broker.log;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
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

/**
 * Remembers what every file contained when it was last flushed. A simulated power loss brings that content back.
 * Unflushed bytes after it may be lost, partly there, or garbage, as on a real disk.
 */
final class PowerLossDisk implements FileOpener {
    private final Map<Path, byte[]> flushed = new HashMap<>();

    @Override
    public synchronized FileChannel open(Path file, OpenOption... options) throws IOException {
        FileChannel channel = FileChannel.open(file, options);
        flushed.putIfAbsent(file, Files.readAllBytes(file));
        return new TrackingChannel(file, channel);
    }

    private synchronized void onFlush(Path file) throws IOException {
        flushed.put(file, Files.readAllBytes(file));
    }

    /** Call this after closing the log. */
    synchronized void losePower(Random random) throws IOException {
        for (Map.Entry<Path, byte[]> entry : flushed.entrySet()) {
            byte[] safe = entry.getValue();
            byte[] written = Files.readAllBytes(entry.getKey());
            byte[] unflushed = written.length > safe.length
                    ? Arrays.copyOfRange(written, safe.length, written.length) : new byte[0];
            byte[] survived = Arrays.copyOf(unflushed, random.nextInt(unflushed.length + 1));
            if (survived.length > 0 && random.nextBoolean()) {
                survived[random.nextInt(survived.length)] ^= 0x55;
            }
            Files.write(entry.getKey(), TestBatches.join(safe, survived));
        }
        flushed.clear();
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
            onFlush(file);
        }

        @Override
        public int read(ByteBuffer target, long position) throws IOException {
            return real.read(target, position);
        }

        @Override
        public int write(ByteBuffer source, long position) throws IOException {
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
