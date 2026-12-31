package broker.protocol;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/** Writes protocol primitive types into a growing buffer. Large byte arrays are not copied into it. */
public final class ByteWriter {
    private static final int LARGE_BYTES = 8192;

    /** Everything before {@link #out}. */
    private final List<byte[]> finished = new ArrayList<>();
    private int finishedBytes;
    private Buffer out = new Buffer();

    private static final class Buffer extends ByteArrayOutputStream {
        /**
         * Unlike {@link #writeTo}, this is not synchronized. In Java 21, a virtual thread that waits inside of
         * synchronized code keeps a real thread busy. A few clients that do not read could then stop all others.
         */
        void writeWithoutLock(OutputStream target) throws IOException {
            target.write(buf, 0, count);
        }
    }

    public void writeBoolean(boolean value) {
        out.write(value ? 1 : 0);
    }

    public void writeInt8(int value) {
        out.write(value);
    }

    public void writeInt16(int value) {
        out.write(value >>> 8);
        out.write(value);
    }

    public void writeInt32(int value) {
        writeInt16(value >>> 16);
        writeInt16(value);
    }

    public void writeInt64(long value) {
        writeInt32((int) (value >>> 32));
        writeInt32((int) value);
    }

    /** INT32 length, then the bytes. The array must not change afterwards. */
    public void writeBytes(byte[] bytes) {
        writeInt32(bytes.length);
        if (bytes.length < LARGE_BYTES) {
            out.writeBytes(bytes);
            return;
        }
        finish(out.toByteArray());
        finish(bytes);
        out = new Buffer();
    }

    private void finish(byte[] bytes) {
        finished.add(bytes);
        finishedBytes = Math.addExact(finishedBytes, bytes.length);
    }

    public void writeUnsignedVarint(int value) {
        while ((value & ~0x7F) != 0) {
            out.write((value & 0x7F) | 0x80);
            value >>>= 7;
        }
        out.write(value);
    }

    public void writeNullableString(String value) {
        if (value == null) {
            writeInt16(-1);
        } else {
            writeString(value);
        }
    }

    public void writeString(String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > Short.MAX_VALUE) {
            throw new IllegalArgumentException("String is too long: " + bytes.length + " bytes");
        }
        writeInt16(bytes.length);
        out.writeBytes(bytes);
    }

    public void writeCompactString(String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        writeUnsignedVarint(bytes.length + 1);
        out.writeBytes(bytes);
    }

    /** INT32 element count, then the elements. */
    public void writeInt32Array(List<Integer> values) {
        writeInt32(values.size());
        for (int value : values) {
            writeInt32(value);
        }
    }

    /** The compact encoding stores length + 1, because 0 means null. */
    public void writeCompactArrayLength(int length) {
        writeUnsignedVarint(length + 1);
    }

    public void writeEmptyTaggedFields() {
        writeUnsignedVarint(0);
    }

    public int size() {
        return Math.addExact(finishedBytes, out.size());
    }

    public void writeTo(OutputStream target) throws IOException {
        for (byte[] bytes : finished) {
            target.write(bytes);
        }
        out.writeWithoutLock(target);
    }

    public byte[] toByteArray() {
        ByteArrayOutputStream all = new ByteArrayOutputStream(size());
        finished.forEach(all::writeBytes);
        all.writeBytes(out.toByteArray());
        return all.toByteArray();
    }
}
