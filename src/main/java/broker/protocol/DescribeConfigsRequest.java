package broker.protocol;

import java.util.ArrayList;
import java.util.List;

public record DescribeConfigsRequest(List<Query> queries) {

    /** @param names the wanted settings, or null for all */
    public record Query(ConfigResource resource, List<String> names) {
    }

    public static DescribeConfigsRequest read(ByteReader in, short version) {
        int count = in.readArrayLength();
        List<Query> queries = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            ConfigResource resource = ConfigResource.read(in);
            int nameCount = in.readNullableArrayLength();
            List<String> names = nameCount < 0 ? null : new ArrayList<>();
            for (int j = 0; j < nameCount; j++) {
                names.add(in.readString());
            }
            queries.add(new Query(resource, names));
        }
        in.readBoolean(); // whether to list where else a value could come from: never done, clients accept that
        if (version >= 3) {
            in.readBoolean(); // whether to include documentation: there is none
        }
        return new DescribeConfigsRequest(queries);
    }
}
