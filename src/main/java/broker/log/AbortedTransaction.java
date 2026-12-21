package broker.log;

/** Tells a reader to ignore the transactional messages of this producer, from the offset on up to its next marker. */
public record AbortedTransaction(long producerId, long firstOffset) {
}
