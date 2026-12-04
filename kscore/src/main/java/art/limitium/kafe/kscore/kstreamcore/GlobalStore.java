package art.limitium.kafe.kscore.kstreamcore;

import org.apache.kafka.streams.processor.StateStore;
import org.apache.kafka.streams.processor.api.ProcessorSupplier;
import org.apache.kafka.streams.state.StoreBuilder;

import javax.annotation.Nonnull;

/**
 * Global store definition: a store every stream thread of the instance reads, filled from all partitions of {@code topic}.
 * <p>
 * The {@code updater} is the only writer: Kafka Streams runs it on the global thread for every record of {@code topic},
 * and also while it rebuilds the store from the topic on startup.
 * <p>
 * A processor declares each global store it reads with
 * {@link KSTopology.ProcessorDefinition#withGlobalStores(GlobalStore[])}, which adds the store to the topology, and gets
 * it with {@code context.getStateStore(definition)}. Reading a global store it did not declare fails the processor's
 * init. A store that {@code requiresDLQ} sends the messages it cannot serve to the processor's DLQ: the topology does
 * not build while a processor declares it without a DLQ.
 *
 * @param store       store builder, logging disabled: the topic is the store's log
 * @param topic       topic the store is filled from
 * @param updater     writes each record of {@code topic} into the store
 * @param requiresDLQ reading the store throws {@link art.limitium.kafe.kscore.kstreamcore.dlq.DLQException}s for the
 *                    messages it cannot serve, so every processor that reads it needs a DLQ
 * @param <K>         topic key type
 * @param <V>         topic value type
 * @param <S>         store type
 */
public record GlobalStore<K, V, S extends StateStore>(@Nonnull StoreBuilder<S> store,
                                                      @Nonnull Topic<K, V> topic,
                                                      @Nonnull ProcessorSupplier<K, V, Void, Void> updater,
                                                      boolean requiresDLQ) {
    /**
     * A global store every processor may read, with or without a DLQ.
     */
    public GlobalStore(@Nonnull StoreBuilder<S> store, @Nonnull Topic<K, V> topic, @Nonnull ProcessorSupplier<K, V, Void, Void> updater) {
        this(store, topic, updater, false);
    }

    /**
     * @return store name, to get the store in a processor
     */
    public String name() {
        return store.name();
    }
}
