package broker.handler;

import broker.log.InvalidBatchException;
import broker.log.InvalidSequenceException;
import broker.log.PartitionLog;
import broker.protocol.ErrorCode;
import broker.protocol.ProduceRequest;
import broker.protocol.ProduceRequest.PartitionData;
import broker.protocol.ProduceRequest.TopicData;
import broker.protocol.ProduceResponse;
import broker.protocol.ProduceResponse.PartitionResult;
import broker.protocol.ProduceResponse.TopicResult;
import broker.topic.PartitionLogs;
import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.List;

/** Stores messages. Each partition in a request succeeds or fails on its own. */
public final class ProduceHandler {
    private static final Logger LOG = System.getLogger(ProduceHandler.class.getName());
    private static final long NONE = -1;

    private final PartitionLogs logs;
    private final AppendSignal signal;

    public ProduceHandler(PartitionLogs logs, AppendSignal signal) {
        this.logs = logs;
        this.signal = signal;
    }

    /** Returns after the messages are on disk. With a single broker, acks 1 and -1 mean the same. */
    public ProduceResponse handle(ProduceRequest request) {
        List<TopicResult> results = new ArrayList<>();
        for (TopicData topic : request.topics()) {
            List<PartitionResult> partitions = new ArrayList<>();
            for (PartitionData partition : topic.partitions()) {
                partitions.add(request.acks() < -1 || request.acks() > 1
                        ? failed(partition, ErrorCode.INVALID_REQUIRED_ACKS, "acks must be -1, 0 or 1")
                        : store(topic.name(), partition));
            }
            results.add(new TopicResult(topic.name(), partitions));
        }
        return new ProduceResponse(results);
    }

    private PartitionResult store(String topic, PartitionData partition) {
        try {
            PartitionLog log = logs.find(topic, partition.index());
            if (log == null) {
                return failed(partition, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, "There is no such partition");
            }
            if (partition.records() == null) {
                return failed(partition, ErrorCode.CORRUPT_MESSAGE, "There are no batches");
            }
            if (PartitionLog.transactionalProducer(partition.records()) != null) {
                return failed(partition, ErrorCode.CORRUPT_MESSAGE, "Transactions are not supported");
            }
            long baseOffset = log.append(partition.records());
            signal.signal();
            return new PartitionResult(partition.index(), ErrorCode.NONE, baseOffset, log.startOffset(), null);
        } catch (InvalidBatchException e) {
            return failed(partition, ErrorCode.CORRUPT_MESSAGE, e.getMessage());
        } catch (InvalidSequenceException e) {
            return failed(partition, switch (e.reason()) {
                case GAP -> ErrorCode.OUT_OF_ORDER_SEQUENCE_NUMBER;
                case OLD_DUPLICATE -> ErrorCode.DUPLICATE_SEQUENCE_NUMBER;
                case OLD_EPOCH -> ErrorCode.INVALID_PRODUCER_EPOCH;
            }, e.getMessage());
        } catch (ClosedChannelException e) {
            return failed(partition, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, "The topic was deleted");
        } catch (IOException e) {
            LOG.log(Level.ERROR, "Cannot store messages in " + topic + "-" + partition.index(), e);
            return failed(partition, ErrorCode.STORAGE_ERROR, "The messages could not be stored");
        }
    }

    private static PartitionResult failed(PartitionData partition, ErrorCode error, String message) {
        return new PartitionResult(partition.index(), error, NONE, NONE, message);
    }
}
