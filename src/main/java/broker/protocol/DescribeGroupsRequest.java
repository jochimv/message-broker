package broker.protocol;

import java.util.ArrayList;
import java.util.List;

public record DescribeGroupsRequest(List<String> groups) {

    public static DescribeGroupsRequest read(ByteReader in, short version) {
        int count = in.readArrayLength();
        List<String> groups = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            groups.add(in.readString());
        }
        if (version >= 3) {
            in.readBoolean(); // whether to include permissions: there are none
        }
        return new DescribeGroupsRequest(groups);
    }
}
