package broker.protocol;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;

/** Reads protocol primitive types from one message. Any malformed input throws {@link ProtocolException}. */
public final class ByteReader {
    private static final int MAX_VARINT_BYTES = 5;
    private static final int MAX_STRING_BYTES = Short.MAX_VALUE;

    private final ByteBuffer buffer;

    public ByteReader(byte[] bytes) {
        this.buffer = ByteBuffer.wrap(bytes);
    }

    public int remaining() {
        return buffer.remaining();
    }

    /** One byte. Any value except 0 is true. */
    public boolean readBoolean() {
        require(1);
        return buffer.get() != 0;
    }

    public byte readInt8() {
        require(1);
        return buffer.get();
    }

    public short readInt16() {
        require(Short.BYTES);
        return buffer.getShort();
    }

    public int readInt32() {
        require(Integer.BYTES);
        return buffer.getInt();
    }

    public long readInt64() {
        require(Long.BYTES);
        return buffer.getLong();
    }

    /** INT32 length, then the bytes. Length -1 is null. */
    public byte[] readNullableBytes() {
        int length = readInt32();
        return length == -1 ? null : readBytes(length);
    }

    /** INT32 length, then the bytes. */
    public byte[] readBytes() {
        return readBytes(readInt32());
    }

    private byte[] readBytes(int length) {
        require(length);
        byte[] bytes = new byte[length];
        buffer.get(bytes);
        return bytes;
    }

    /** Seven bits per byte, lowest bits first; the high bit means another byte follows. */
    public int readUnsignedVarint() {
        int value = 0;
        for (int i = 0; i < MAX_VARINT_BYTES; i++) {
            require(1);
            int current = buffer.get() & 0xFF;
            if (i == MAX_VARINT_BYTES - 1 && current > 0x0F) {
                throw new ProtocolException("Varint does not fit in 32 bits");
            }
            value |= (current & 0x7F) << (7 * i);
            if ((current & 0x80) == 0) {
                return value;
            }
        }
        throw new AssertionError("unreachable: the fifth byte either ends the varint or is rejected");
    }

    /** INT16 length, then UTF-8 bytes. */
    public String readString() {
        return readUtf8(readInt16());
    }

    /** INT16 length, then UTF-8 bytes. Length -1 is null. */
    public String readNullableString() {
        int length = readInt16();
        if (length == -1) {
            return null;
        }
        return readUtf8(length);
    }

    /** Unsigned varint holding length + 1, then UTF-8 bytes. */
    public String readCompactString() {
        int lengthPlusOne = readUnsignedVarint();
        if (lengthPlusOne == 0) {
            throw new ProtocolException("Null is not allowed for this string");
        }
        return readUtf8(lengthPlusOne - 1);
    }

    /** Like {@link #readCompactString}, but the length 0 means null. */
    public String readCompactNullableString() {
        int lengthPlusOne = readUnsignedVarint();
        return lengthPlusOne == 0 ? null : readUtf8(lengthPlusOne - 1);
    }

    /** Unsigned varint holding the element count + 1. */
    public int readCompactArrayLength() {
        int length = readUnsignedVarint() - 1;
        require(length);
        return length;
    }

    /** Like {@link #readCompactArrayLength}, but returns -1 for a null array. */
    public int readCompactNullableArrayLength() {
        int length = readUnsignedVarint() - 1;
        if (length != -1) {
            require(length);
        }
        return length;
    }

    /** INT32 element count. */
    public int readArrayLength() {
        int length = readInt32();
        // Every element takes at least one byte, so callers can safely allocate this many.
        require(length);
        return length;
    }

    /** INT32 element count, or -1 for a null array. */
    public int readNullableArrayLength() {
        int length = readInt32();
        if (length != -1) {
            require(length);
        }
        return length;
    }

    /** Skips the tagged fields that end every structure in the flexible encoding. */
    public void skipTaggedFields() {
        int count = readUnsignedVarint();
        // Compared as unsigned. Every field consumes at least two bytes, so a false count soon runs out of input.
        for (int i = 0; i != count; i++) {
            readUnsignedVarint(); // tag
            int size = readUnsignedVarint();
            require(size);
            buffer.position(buffer.position() + size);
        }
    }

    /** Leftover bytes mean that both sides disagree about the layout. */
    public void expectEnd() {
        if (buffer.hasRemaining()) {
            throw new ProtocolException(buffer.remaining() + " unexpected bytes after the message");
        }
    }

    private String readUtf8(int length) {
        require(length);
        if (length > MAX_STRING_BYTES) { // only possible for compact strings
            throw new ProtocolException("A string has " + length + " bytes");
        }
        ByteBuffer slice = buffer.slice(buffer.position(), length);
        buffer.position(buffer.position() + length);
        try {
            return StandardCharsets.UTF_8.newDecoder().decode(slice).toString();
        } catch (CharacterCodingException e) {
            throw new ProtocolException("String is not valid UTF-8");
        }
    }

    private void require(int count) {
        if (count < 0) {
            throw new ProtocolException("Invalid length " + count);
        }
        if (count > buffer.remaining()) {
            throw new ProtocolException("Message ends early: need " + count + " bytes, have " + buffer.remaining());
        }
    }
}
