package art.limitium.kafe.kscore;

import art.limitium.kafe.kscore.kstreamcore.GlobalStore;
import art.limitium.kafe.kscore.kstreamcore.KSTopology;
import art.limitium.kafe.kscore.kstreamcore.Topic;
import art.limitium.kafe.kscore.kstreamcore.processor.ExtendedProcessor;
import art.limitium.kafe.kscore.kstreamcore.processor.ExtendedProcessorContext;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.config.KafkaStreamsConfiguration;

import java.util.Map;
import java.util.Properties;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * A processor reads the global stores it declares, and one that requires a DLQ only from a processor that has one.
 */
class KSGlobalStoreTest {
    static final Topic<String, String> IN = new Topic<>("test.in", Serdes.String(), Serdes.String());
    static final Topic<String, String> OTHER_IN = new Topic<>("test.in.other", Serdes.String(), Serdes.String());
    static final Topic<String, String> OUT = new Topic<>("test.out", Serdes.String(), Serdes.String());
    static final Topic<String, String> DLQ = new Topic<>("test.dlq", Serdes.String(), Serdes.String());
    static final GlobalStore<String, String, KeyValueStore<String, String>> RATES = rates("rates", false);
    static final GlobalStore<String, String, KeyValueStore<String, String>> STRICT_RATES = rates("strict-rates", true);

    /** Answers each incoming key with its rate from the global store. */
    static class Pricing implements ExtendedProcessor<String, String, String, String> {
        private final GlobalStore<String, String, KeyValueStore<String, String>> rates;
        private ExtendedProcessorContext<String, String, String, String> context;
        private KeyValueStore<String, String> store;

        Pricing(GlobalStore<String, String, KeyValueStore<String, String>> rates) {
            this.rates = rates;
        }

        @Override
        public void init(ExtendedProcessorContext<String, String, String, String> context) {
            this.context = context;
            this.store = context.getStateStore(rates);
        }

        @Override
        public void process(Record<String, String> record) {
            context.send(OUT, record.withValue(store.get(record.key())));
        }
    }

    /** Pricing again, as a processor of its own. */
    static class OtherPricing extends Pricing {
        OtherPricing(GlobalStore<String, String, KeyValueStore<String, String>> rates) {
            super(rates);
        }
    }

    @Test
    void aProcessorReadsTheGlobalStoresItDeclares() {
        try (TopologyTestDriver driver = driver(topology -> topology
                .addProcessor(() -> new Pricing(RATES))
                .withSource(IN)
                .withGlobalStores(RATES)
                .withSink(OUT)
                .done())) {
            driver.createInputTopic("rates", new StringSerializer(), new StringSerializer()).pipeInput("EUR", "1.08");
            driver.createInputTopic(IN.topic, new StringSerializer(), new StringSerializer()).pipeInput("EUR", "trade");

            assertEquals("1.08", driver.createOutputTopic(OUT.topic, new StringDeserializer(), new StringDeserializer()).readValue());
        }
    }

    @Test
    void aProcessorThatDeclaresAStoreRequiringADlqHasOne() {
        IllegalStateException e = assertThrows(IllegalStateException.class, () -> build(topology -> topology
                .addProcessor(() -> new Pricing(STRICT_RATES))
                .withSource(IN)
                .withGlobalStores(STRICT_RATES)
                .withSink(OUT)
                .done()));
        assertEquals("Processor KSGlobalStoreTest$Pricing reads global store strict-rates, which sends the messages it "
                + "cannot serve to the DLQ, and has no DLQ: add withDLQ to it", e.getMessage());

        build(topology -> topology
                .addProcessor(() -> new Pricing(STRICT_RATES))
                .withSource(IN)
                .withGlobalStores(STRICT_RATES)
                .withSink(OUT)
                .withDLQ(DLQ, (failed, dlqContext, errorMessage, exception) -> failed.withValue(errorMessage))
                .done());
    }

    @Test
    void aProcessorReadsNoGlobalStoreItDidNotDeclare() {
        Exception e = assertThrows(Exception.class, () -> driver(topology -> topology
                .addProcessor(() -> new Pricing(RATES))
                .withSource(IN)
                .withGlobalStores(RATES)
                .withSink(OUT)
                .done()
                .addProcessor(() -> new OtherPricing(RATES))
                .withSource(OTHER_IN)
                .withSink(OUT)
                .done()).close());
        assertEquals("Processor KSGlobalStoreTest$OtherPricing reads global store rates without declaring it: "
                + "add withGlobalStores to its definition", rootCause(e).getMessage());
    }

    @Test
    void twoGlobalStoresDoNotShareAName() {
        IllegalStateException e = assertThrows(IllegalStateException.class, () -> build(topology -> topology
                .addProcessor(() -> new Pricing(RATES))
                .withSource(IN)
                .withGlobalStores(RATES)
                .withSink(OUT)
                .done()
                .addProcessor(() -> new OtherPricing(RATES))
                .withSource(OTHER_IN)
                .withGlobalStores(rates("rates", false))
                .withSink(OUT)
                .done()));
        assertEquals("Two different global stores are named rates: declare one definition in every processor that reads it",
                e.getMessage());
    }

    static GlobalStore<String, String, KeyValueStore<String, String>> rates(String name, boolean requiresDLQ) {
        return new GlobalStore<>(
                Stores.keyValueStoreBuilder(Stores.inMemoryKeyValueStore(name), Serdes.String(), Serdes.String()).withLoggingDisabled(),
                new Topic<>(name, Serdes.String(), Serdes.String()),
                () -> new Processor<String, String, Void, Void>() {
                    private KeyValueStore<String, String> store;

                    @Override
                    public void init(ProcessorContext<Void, Void> context) {
                        store = context.getStateStore(name);
                    }

                    @Override
                    public void process(Record<String, String> record) {
                        store.put(record.key(), record.value());
                    }
                },
                requiresDLQ);
    }

    static Topology build(Consumer<KSTopology> definition) {
        Topology topology = new Topology();
        KSTopology ksTopology = new KSTopology(topology, new KafkaStreamsConfiguration(Map.of()));
        definition.accept(ksTopology);
        ksTopology.buildTopology();
        return topology;
    }

    static TopologyTestDriver driver(Consumer<KSTopology> definition) {
        Properties properties = new Properties();
        properties.put(StreamsConfig.APPLICATION_ID_CONFIG, "global-store-test");
        properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        return new TopologyTestDriver(build(definition), properties);
    }

    static Throwable rootCause(Throwable e) {
        while (e.getCause() != null) {
            e = e.getCause();
        }
        return e;
    }
}
