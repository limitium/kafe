package art.limitium.kafe.kscore.kstreamcore;

import art.limitium.kafe.kscore.kstreamcore.KSTopology.SinkDefinition;
import art.limitium.kafe.kscore.kstreamcore.processor.ExtendedProcessorContext;
import org.apache.kafka.streams.processor.TopicNameExtractor;
import org.apache.kafka.streams.processor.api.Record;

import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;


/**
 * Sink that delivers every record to all partitions of its topic.
 * <p>
 * The sink's partitioner returns every partition, so Kafka Streams serializes the record once and sends a copy to each
 * partition. Every copy is the record given to {@link ExtendedProcessorContext#broadcast(Broadcast, Record)}, key included:
 * read the partition from the consumed record, not from its key.
 *
 * @param <K> topic key type
 * @param <V> topic value type
 */
public class Broadcast<K, V> extends SinkDefinition<K, V> {
    /**
     * Define broadcast. Message will be sent to all {@code topic} partitions via {@link ExtendedProcessorContext#broadcast(Broadcast, Record)}
     *
     * @param topic              definition to broadcast
     * @param topicNameExtractor
     */
    public Broadcast(Topic<K, V> topic, TopicNameExtractor<K, V> topicNameExtractor) {
        super(topic, topicNameExtractor, (topicName, key, value, numPartitions) -> allPartitions(numPartitions));
    }

    /**
     * @param topic
     * @see #Broadcast(Topic, TopicNameExtractor)
     */
    public Broadcast(Topic<K, V> topic) {
        this(topic, null);
    }

    private static Optional<Set<Integer>> allPartitions(int numPartitions) {
        return Optional.of(IntStream.range(0, numPartitions).boxed().collect(Collectors.toUnmodifiableSet()));
    }
}
