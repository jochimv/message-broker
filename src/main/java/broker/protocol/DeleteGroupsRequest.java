package broker.protocol;

import java.util.ArrayList;
import java.util.List;

public record DeleteGroupsRequest(List<String> groups) {

    /** Versions 0 and 1 have the same layout. */
    public static DeleteGroupsRequest read(ByteReader in) {
        int count = in.readArrayLength();
        List<String> groups = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            groups.add(in.readString());
        }
        return new DeleteGroupsRequest(groups);
    }
}
