package art.limitium.kafe.kscore.kstreamcore.processor;

import art.limitium.kafe.kscore.kstreamcore.Broadcast;
import art.limitium.kafe.kscore.kstreamcore.GlobalStore;
import art.limitium.kafe.kscore.kstreamcore.Downstream;
import art.limitium.kafe.kscore.kstreamcore.KSTopology;
import art.limitium.kafe.kscore.kstreamcore.Topic;
import art.limitium.kafe.ksmodel.audit.Audit;
import art.limitium.kafe.ksmodel.downstream.Request;
import art.limitium.kafe.sequencer.Sequencer;
import art.limitium.kafe.kscore.kstreamcore.downstream.DownstreamDefinition;
import art.limitium.kafe.kscore.kstreamcore.dlq.DLQException;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.streams.processor.StateStore;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.processor.api.RecordMetadata;
import org.apache.kafka.streams.state.IndexedKeyValueStore;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.WrappedIndexedKeyValueStore;
import org.apache.kafka.streams.state.WrappedKeyValueStore;
import org.apache.kafka.streams.state.internals.IndexedMeteredKeyValueStore;
import org.apache.kafka.streams.state.internals.ProcessorPostInitListener;
import org.apache.kafka.streams.state.internals.WrappedStateStore;
import org.apache.kafka.streams.state.internals.WrapperSupplierFactoryAware;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

public class ExtendedProcessorContext<KIn, VIn, KOut, VOut> extends ProcessorContextComposer<KOut, VOut> implements DLQContext {
    Logger logger = LoggerFactory.getLogger(getClass());
    public static final String SEQUENCER_NAMESPACE = "sequencer.namespace";
    private final Sequencer sequencer;
    private final ProcessorMeta<KIn, VIn, KOut, VOut> processorMeta;
    private Record<KIn, VIn> incomingRecord;

    private int sequencesCounter = 0;
    private long startProcessing = 0;

    private final TradeDateEvaluator<KIn, VIn, KOut, VOut> tradeDateEvaluator;
    private LocalDate tradeDate;

    public ExtendedProcessorContext(ProcessorContext<KOut, VOut> context, ProcessorMeta<KIn, VIn, KOut, VOut> processorMeta) {
        this(context, processorMeta, (incoming, ctx) -> TradeDateEvaluator.fromRecordTimestamp(incoming));
    }

    public ExtendedProcessorContext(ProcessorContext<KOut, VOut> context, ProcessorMeta<KIn, VIn, KOut, VOut> processorMeta, TradeDateEvaluator<KIn, VIn, KOut, VOut> tradeDateEvaluator) {
        super(context);
        this.processorMeta = processorMeta;
        this.tradeDateEvaluator = tradeDateEvaluator;
        this.sequencer = new Sequencer(this::currentLocalTimeMs, (Integer) context.appConfigs().getOrDefault(SEQUENCER_NAMESPACE, 0), context.taskId().partition());
    }

    Map<String, StateStore> stores = new HashMap<>();

    /**
     * Gets a global store by its definition, typed: {@code RatesStore rates = context.getStateStore(RATES)}.
     *
     * @param globalStore definition the processor declared with
     *                    {@link KSTopology.ProcessorDefinition#withGlobalStores(GlobalStore[])}
     * @return the store
     * @throws IllegalStateException when the processor did not declare it
     */
    public <S extends StateStore> S getStateStore(GlobalStore<?, ?, S> globalStore) {
        return getStateStore(globalStore.name());
    }

    @Override
    @SuppressWarnings({"unchecked", "rawtypes"})
    public <S extends StateStore> S getStateStore(String name) {
        if (processorMeta.topologyGlobalStoreNames.contains(name) && !processorMeta.globalStoreNames.contains(name)) {
            throw new IllegalStateException("Processor " + processorMeta.name + " reads global store " + name
                    + " without declaring it: add withGlobalStores to its definition");
        }
        return (S) stores.computeIfAbsent(name, s -> {
            S stateStore = ExtendedProcessorContext.this.context.getStateStore(name);

            if (stateStore instanceof WrappedStateStore wrappedStateStore) {
                if (wrappedStateStore.wrapped() instanceof WrapperSupplierFactoryAware wrapperSupplierFactoryAware) {
                    if (wrapperSupplierFactoryAware instanceof IndexedMeteredKeyValueStore indexedKeyValueStore) {
                        return new WrappedIndexedKeyValueDecorator(indexedKeyValueStore, wrapperSupplierFactoryAware, this);
                    }
                    if (wrapperSupplierFactoryAware instanceof KeyValueStore kvStore) {
                        return new WrappedKeyValueDecorator(kvStore, wrapperSupplierFactoryAware, this);
                    }
                }
                if (wrappedStateStore.wrapped() instanceof WrappedKeyValueStore wrappedKeyValueStore) {
                    return wrappedKeyValueStore;
                }
                if (wrappedStateStore.wrapped() instanceof IndexedKeyValueStore indexedKeyValueStore) {
                    return indexedKeyValueStore;
                }
            }
            return stateStore;
        });
    }


    /**
     * Generate next sequence based on stream time and partition. Might stuck if consumes more than 2^{@link Sequencer#SEQUENCE_BITS} messages in a single millisecond.
     *
     * @return a new sequence
     */
    @Override
    public long getNextSequence() {
        sequencesCounter++;
        return sequencer.getNext();
    }

    /**
     * Trade date bound to the current incoming message, evaluated once before the processor started to process it.
     *
     * @return trade date, or {@code null} if no message is being processed or its evaluation failed - the latter is
     * observable from a {@link art.limitium.kafe.kscore.kstreamcore.dlq.DLQTransformer} handling that failure
     * @see ExtendedProcessor#evaluateTradeDate(Record, ExtendedProcessorContext)
     */
    public LocalDate getTradeDate() {
        return tradeDate;
    }

    public Headers getIncomingRecordHeaders() {
        return incomingRecord != null ? incomingRecord.headers() : null;
    }

    public long getIncomingRecordTimestamp() {
        return incomingRecord != null ? incomingRecord.timestamp() : -1L;
    }


    /**
     * Sends message to sink topic
     *
     * @param topic   sink topic
     * @param record  message to send
     * @param <KOutl> topic key type
     * @param <VOutl> topic value type
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public <KOutl, VOutl> void send(Topic<KOutl, VOutl> topic, Record<KOutl, VOutl> record) {
        forward((Record) record, KSTopology.TopologyNameGenerator.sinkName(topic));
    }

    /**
     * Broadcast message to all topic partitions: one send, the {@link Broadcast} sink's partitioner multicasts it.
     * Every copy is the same record: same key, value, timestamp and headers.
     *
     * @param broadcast broadcast definition
     * @param record    message to send
     * @param <KOutl>   topic key type
     * @param <VOutl>   topic value type
     */
    public <KOutl, VOutl> void broadcast(Broadcast<KOutl, VOutl> broadcast, Record<KOutl, VOutl> record) {
        send(broadcast.topic(), record);
    }

    /**
     * Broadcast message with a {@code null} key, the current time and the incoming message headers to all topic partitions.
     *
     * @see #broadcast(Broadcast, Record)
     */
    public <KOutl, VOutl> void broadcast(Broadcast<KOutl, VOutl> broadcast, VOutl value) {
        broadcast(broadcast, new Record<>(null, value, currentLocalTimeMs(), Optional.ofNullable(incomingRecord).map(Record::headers).orElse(null)));
    }

    public boolean hasDLQ() {
        return processorMeta.dlqTopic != null && processorMeta.dlqTransformer != null;
    }

    public void sendToDLQ(Record<KIn, VIn> failed, Exception exception) {
        String message = exception != null ? exception.getMessage() : null;
        sendToDLQ(failed, message, exception);
    }

    /**
     * Sends message to DLQ topic.
     *
     * @param failed       incoming message
     * @param errorMessage additional explanation
     * @param exception    if occurs
     * @see #sendToDLQ(Record, Exception)
     */
    public void sendToDLQ(Record<KIn, VIn> failed, @Nullable String errorMessage, @Nullable Exception exception) {
        sendToDLQ(failed, errorMessage, exception, this);
    }

    /**
     * Sends message to DLQ topic.
     *
     * @param failed       incoming message
     * @param errorMessage additional explanation
     * @param exception    if occurs
     * @param dlqContext   custom dlq context
     * @see #sendToDLQ(Record, Exception)
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public void sendToDLQ(Record<KIn, VIn> failed, @Nullable String errorMessage, @Nullable Exception exception, DLQContext dlqContext) {
        if (processorMeta.dlqTopic == null || processorMeta.dlqTransformer == null) {
            throw new RuntimeException("DLQ wasn't setup properly. Use KSTopology.addProcessor().withDLQ() method to set.");
        }
        Record dlqRecord = processorMeta.dlqTransformer.transform(
                failed,
                dlqContext,
                errorMessage,
                exception);

        send(processorMeta.dlqTopic, dlqRecord);
    }

    @SuppressWarnings("unchecked")
    public <RequestData> Downstream<RequestData, KOut, VOut> getDownstream(String name) {
        DownstreamDefinition<RequestData, KOut, VOut> downstreamDefinition = (DownstreamDefinition<RequestData, KOut, VOut>) processorMeta.downstreamDefinitions.get(name);
        if (downstreamDefinition == null) {
            throw new RuntimeException("Unable to find downstream with name:" + name + ", in " + this);
        }

        WrappedKeyValueStore<Long, RequestData, Audit> requestDataOriginals = getStateStore(downstreamDefinition.getStoreName(DownstreamDefinition.STORE_REQUEST_DATA_ORIGINALS_NAME));
        WrappedKeyValueStore<Long, RequestData, Audit> requestDataOverrides = getStateStore(downstreamDefinition.getStoreName(DownstreamDefinition.STORE_REQUEST_DATA_OVERRIDES_NAME));
        WrappedIndexedKeyValueStore<String, Request, Audit> requests = getStateStore(downstreamDefinition.getStoreName(DownstreamDefinition.STORE_REQUESTS_NAME));

        Downstream<RequestData, KOut, VOut> downstream = new Downstream<>(
                name,
                this,
                downstreamDefinition.requestDataOverrider,
                downstreamDefinition.requestConverter,
                downstreamDefinition.correlationIdGenerator,
                requestDataOriginals,
                requestDataOverrides,
                requests,
                downstreamDefinition.sink.topic(),
                downstreamDefinition.replyDefinition == null
        );
        logger.info("ExtendedContext {}-{} creates `{}` {}, with request store {}", this, taskId().partition(), downstreamDefinition.name, downstream, requests);
        return downstream;
    }

    /**
     * Return the topic name of the current input record; could be {@code ""} if it is not
     * available.
     * <p> For example, if this method is invoked within a @link Punctuator#punctuate(long)
     * punctuation callback}, or while processing a record that was forwarded by a punctuation
     * callback, the record won't have an associated topic.
     *
     * @return the topic name
     */
    @Override
    public String getTopic() {
        return recordMetadata().map(RecordMetadata::topic).orElse("");
    }

    /**
     * Return the partition id of the current input record; could be {@code -1} if it is not
     * available.
     *
     * <p> For example, if this method is invoked within a @link Punctuator#punctuate(long)
     * punctuation callback}, or while processing a record that was forwarded by a punctuation
     * callback, the record won't have an associated partition id.
     *
     * @return the offset
     */
    @Override
    public long getOffset() {
        return recordMetadata().map(RecordMetadata::offset).orElse(-1L);
    }

    /**
     * Return the offset of the current input record; could be -1 if it is not available.
     *
     * <p> For example, if this method is invoked within a @link Punctuator#punctuate(long)
     * punctuation callback}, or while processing a record that was forwarded by a punctuation
     * callback, the record won't have an associated offset.
     *
     * @return the partition id
     */
    @Override
    public int getPartition() {
        return recordMetadata().map(RecordMetadata::partition).orElse(-1);
    }

    protected void beginProcessing(Record<KIn, VIn> incomingRecord) {
        this.incomingRecord = incomingRecord;
        this.sequencesCounter = 0;
        this.startProcessing = System.nanoTime();
        //cleared before evaluation might throw, so a previous record trade date never leaks into a DLQ envelope
        this.tradeDate = null;
        this.tradeDate = evaluateTradeDate(incomingRecord);
    }

    private LocalDate evaluateTradeDate(Record<KIn, VIn> incomingRecord) {
        LocalDate evaluated;
        try {
            evaluated = tradeDateEvaluator.evaluate(incomingRecord, this);
        } catch (DLQException e) {
            //evaluator supplied its own reason and codes, keep them
            throw e;
        } catch (Exception e) {
            throw new TradeDateEvaluationException("Unable to evaluate trade date: " + e.getMessage(), e);
        }
        if (evaluated == null) {
            throw new TradeDateEvaluationException("Trade date evaluator returned null");
        }
        return evaluated;
    }

    public void endProcessing() {
        Object key = incomingRecord != null ? incomingRecord.key() : null;
        logger.info("Processed record with key: {}, generated sequences: {}, elapsed: {} ms", key, sequencesCounter, String.format("%.2f", (System.nanoTime() - this.startProcessing) * 1f / 1_000_000));
    }

    @SuppressWarnings("unchecked")
    protected void postProcessorInit() {
        logger.info("PostInit extendedContext {}, post init stores", this);
        processorMeta.storeNames.stream()
                .map(this::getStateStore)
                .filter(ProcessorPostInitListener.class::isInstance)
                .map(ProcessorPostInitListener.class::cast)
                .peek(s -> logger.info("PostInit store {}", s))
                .forEach(listener -> listener.onPostInit(this));
    }
}
