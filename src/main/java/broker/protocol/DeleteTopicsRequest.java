package broker.protocol;

import java.util.ArrayList;
import java.util.List;

public record DeleteTopicsRequest(List<String> topics) {

    /** Versions 1 to 3 have the same layout. */
    public static DeleteTopicsRequest read(ByteReader in) {
        int count = in.readArrayLength();
        List<String> topics = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            topics.add(in.readString());
        }
        in.readInt32(); // timeout: the response is sent when the deletion is complete
        return new DeleteTopicsRequest(topics);
    }
}
