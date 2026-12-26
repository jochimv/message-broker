package broker.net;

import broker.protocol.ProtocolException;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;

/** Splits a byte stream into frames: a 4-byte big-endian length, then that many bytes. */
final class FrameReader {
    private final DataInputStream in;

    /** @param in must support {@link InputStream#mark} */
    FrameReader(InputStream in) {
        this.in = new DataInputStream(in);
    }

    /**
     * Blocks until the length of the next frame has arrived. {@link #readBody} must follow.
     *
     * @return the length, or -1 if the peer closed the stream between two frames
     * @throws ProtocolException if the length is negative or over the maximum
     * @throws EOFException if the stream ends inside the length
     */
    int readLength(int maxFrameBytes) throws IOException {
        int firstByte = in.read();
        if (firstByte == -1) {
            return -1;
        }
        int length = firstByte << 24 | in.readUnsignedByte() << 16 | in.readUnsignedShort();
        if (length < 0 || length > maxFrameBytes) {
            throw new ProtocolException("Frame length " + length + " is outside 0.." + maxFrameBytes);
        }
        return length;
    }

    /** Looks at the first two bytes of the frame, which say what type of request it is. Returns -1 without them. */
    int readApiKey(int length) throws IOException {
        if (length < Short.BYTES) {
            return -1;
        }
        in.mark(Short.BYTES);
        short key = in.readShort();
        in.reset();
        return key;
    }

    /** @throws EOFException if the stream ends first */
    byte[] readBody(int length) throws IOException {
        // readNBytes allocates as data arrives, so a false length alone does not reserve that much memory.
        byte[] frame = in.readNBytes(length);
        if (frame.length < length) {
            throw new EOFException("Stream ended after " + frame.length + " of " + length + " frame bytes");
        }
        return frame;
    }
}
