package broker.protocol;

import java.util.List;

public record ApiVersionsResponse(ErrorCode error, List<VersionRange> apis) {

    public record VersionRange(short apiKey, short minVersion, short maxVersion) {
    }

    public void write(ByteWriter out, short version) {
        boolean flexible = ApiKey.API_VERSIONS.isFlexible(version);
        out.writeInt16(error.code());
        if (flexible) {
            out.writeCompactArrayLength(apis.size());
        } else {
            out.writeInt32(apis.size());
        }
        for (VersionRange api : apis) {
            out.writeInt16(api.apiKey());
            out.writeInt16(api.minVersion());
            out.writeInt16(api.maxVersion());
            if (flexible) {
                out.writeEmptyTaggedFields();
            }
        }
        if (version >= 1) {
            out.writeInt32(0); // throttle time: this broker never throttles
        }
        if (flexible) {
            out.writeEmptyTaggedFields();
        }
    }
}
