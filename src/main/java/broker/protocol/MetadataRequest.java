package broker.protocol;

import java.util.ArrayList;
import java.util.List;

/** Asks about the broker and some topics. The topic list is null when the client wants all topics. */
public record MetadataRequest(List<String> topics) {

    public static MetadataRequest read(ByteReader in, short version) {
        int count = in.readNullableArrayLength();
        List<String> topics = count == -1 ? null : new ArrayList<>();
        for (int i = 0; i < count; i++) {
            topics.add(in.readString());
        }
        if (version >= 4) {
            in.readBoolean(); // allow auto-creation: this broker never creates topics this way
        }
        if (version >= 8) {
            in.readBoolean(); // include cluster authorized operations: not supported
            in.readBoolean(); // include topic authorized operations: not supported
        }
        return new MetadataRequest(topics);
    }
}
