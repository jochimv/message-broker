package broker.protocol;

/** Asks which request types and versions the broker supports. The client software fields are null before version 3. */
public record ApiVersionsRequest(String clientSoftwareName, String clientSoftwareVersion) {

    public static ApiVersionsRequest read(ByteReader in, short version) {
        if (!ApiKey.API_VERSIONS.isFlexible(version)) {
            return new ApiVersionsRequest(null, null);
        }
        ApiVersionsRequest request = new ApiVersionsRequest(in.readCompactString(), in.readCompactString());
        in.skipTaggedFields();
        return request;
    }
}
