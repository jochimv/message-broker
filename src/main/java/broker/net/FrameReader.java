package broker.net;

import broker.protocol.ProtocolException;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;

/** Splits a byte stream into frames: a 4-byte big-endian length, then that many bytes. */
final class FrameReader {
    private final DataInputStream in;
    private final int maxFrameBytes;

    FrameReader(InputStream in, int maxFrameBytes) {
        this.in = new DataInputStream(in);
        this.maxFrameBytes = maxFrameBytes;
    }

    /**
     * Blocks until a whole frame has arrived.
     *
     * @return the frame without its length, or null if the peer closed the stream between two frames
     * @throws ProtocolException if the length is negative or over the maximum
     * @throws EOFException if the stream ends inside a frame
     */
    byte[] readFrame() throws IOException {
        int firstByte = in.read();
        if (firstByte == -1) {
            return null;
        }
        int length = firstByte << 24 | in.readUnsignedByte() << 16 | in.readUnsignedShort();
        if (length < 0 || length > maxFrameBytes) {
            throw new ProtocolException("Frame length " + length + " is outside 0.." + maxFrameBytes);
        }
        // readNBytes allocates as data arrives, so a false length alone does not reserve that much memory.
        byte[] frame = in.readNBytes(length);
        if (frame.length < length) {
            throw new EOFException("Stream ended after " + frame.length + " of " + length + " frame bytes");
        }
        return frame;
    }
}
