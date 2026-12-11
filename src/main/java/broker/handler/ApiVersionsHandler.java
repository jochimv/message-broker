package broker.handler;

import broker.protocol.ApiKey;
import broker.protocol.ApiVersionsRequest;
import broker.protocol.ApiVersionsResponse;
import broker.protocol.ApiVersionsResponse.VersionRange;
import broker.protocol.ErrorCode;
import java.util.Arrays;
import java.util.List;

public final class ApiVersionsHandler {
    private static final List<VersionRange> SUPPORTED = Arrays.stream(ApiKey.values())
            .map(key -> new VersionRange(key.id(), key.minVersion(), key.maxVersion()))
            .toList();

    public ApiVersionsResponse handle(ApiVersionsRequest request) {
        return new ApiVersionsResponse(ErrorCode.NONE, SUPPORTED);
    }

    /** Includes the supported list, so the client can retry with a version that works. */
    public ApiVersionsResponse handleUnsupportedVersion() {
        return new ApiVersionsResponse(ErrorCode.UNSUPPORTED_VERSION, SUPPORTED);
    }
}
