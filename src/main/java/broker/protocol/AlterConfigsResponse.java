package broker.protocol;

import java.util.List;

public record AlterConfigsResponse(List<Result> results) {

    /** @param message explains the error, or null */
    public record Result(ConfigResource resource, ErrorCode error, String message) {
    }

    public void write(ByteWriter out) {
        out.writeInt32(0); // throttle time: this broker never throttles
        out.writeInt32(results.size());
        for (Result result : results) {
            out.writeInt16(result.error().code());
            out.writeNullableString(result.message());
            result.resource().write(out);
        }
    }
}
