package broker.protocol;

import java.util.ArrayList;
import java.util.List;

/** Asks to change single settings, or with validateOnly just to check whether they are valid. */
public record AlterConfigsRequest(List<Change> changes, boolean validateOnly) {
    public static final byte SET = 0;
    public static final byte DELETE = 1;

    public record Change(ConfigResource resource, List<Entry> entries) {
    }

    /** @param operation {@link #SET}, {@link #DELETE}, or others for settings that are lists */
    public record Entry(String name, byte operation, String value) {
    }

    /** This is IncrementalAlterConfigs. The older AlterConfigs replaces all settings and is not supported. */
    public static AlterConfigsRequest read(ByteReader in) {
        int count = in.readArrayLength();
        List<Change> changes = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            ConfigResource resource = ConfigResource.read(in);
            int entryCount = in.readArrayLength();
            List<Entry> entries = new ArrayList<>();
            for (int j = 0; j < entryCount; j++) {
                entries.add(new Entry(in.readString(), in.readInt8(), in.readNullableString()));
            }
            changes.add(new Change(resource, entries));
        }
        return new AlterConfigsRequest(changes, in.readBoolean());
    }
}
