package broker.protocol;

import java.util.List;

/** @param mechanisms what the client can choose from */
public record SaslHandshakeResponse(ErrorCode error, List<String> mechanisms) {

    public void write(ByteWriter out) {
        out.writeInt16(error.code());
        out.writeInt32(mechanisms.size());
        for (String mechanism : mechanisms) {
            out.writeString(mechanism);
        }
    }
}
