package broker.group;

/** How far a consumer group has read a partition. The metadata is a note from the client, or null. */
public record CommittedOffset(long offset, String metadata) {
}
