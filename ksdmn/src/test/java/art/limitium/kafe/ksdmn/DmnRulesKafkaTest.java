package art.limitium.kafe.ksdmn;

import art.limitium.kafe.kscore.KStreamApplication;
import art.limitium.kafe.kscore.kstreamcore.GlobalStore;
import art.limitium.kafe.kscore.kstreamcore.KStreamInfraCustomizer;
import art.limitium.kafe.kscore.kstreamcore.Topic;
import art.limitium.kafe.kscore.kstreamcore.processor.ExtendedProcessor;
import art.limitium.kafe.kscore.kstreamcore.dlq.DLQException;
import art.limitium.kafe.kscore.kstreamcore.processor.ExtendedProcessorContext;
import art.limitium.kafe.kscore.test.BaseKStreamApplicationTests;
import art.limitium.kafe.kscore.test.KafkaTest;
import com.google.gson.Gson;
import limitium.art.camunda.evaluator.Evaluation;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.processor.api.Record;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * A stream application runs the rules camunda-eval deploys to its topic: one global {@link DmnRulesStore} read by a
 * processor that prices trades with the demo's fee rules, each file loaded as its record comes.
 */
@KafkaTest(
        topics = {"test.in.trades", "dmn-test-dev"},
        consumers = {"test.out.fees", "test.out.fees.dlq"},
        partitions = 1,
        configs = {
                KStreamApplication.class,
                BaseKStreamApplicationTests.BaseKafkaTestConfig.class,
                DmnRulesKafkaTest.TopologyConfig.class
        })
class DmnRulesKafkaTest extends BaseKStreamApplicationTests {
    static final Topic<String, String> TRADES = new Topic<>("test.in.trades", Serdes.String(), Serdes.String());
    static final Topic<String, String> FEES = new Topic<>("test.out.fees", Serdes.String(), Serdes.String());
    static final Topic<String, String> DLQ = new Topic<>("test.out.fees.dlq", Serdes.String(), Serdes.String());
    static final Topic<String, String> RULES_TOPIC = new Topic<>("dmn-test-dev", Serdes.String(), Serdes.String());
    static final String NOT_LOADED = "dlq DMN_RULE_NOT_AVAILABLE fee: fee is not loaded; nothing loaded from dmn-test-dev";
    static final GlobalStore<String, String, DmnRulesStore> RULES = DmnRulesStore.globalStore("rules", RULES_TOPIC.topic, "dev");

    static final String A = "aaaaaaa000000000000000000000000000000000";
    static final String B = "bbbbbbb000000000000000000000000000000000";
    static final String C = "ccccccc000000000000000000000000000000000";
    static final String D = "ddddddd000000000000000000000000000000000";
    static final String FEE = resource("/rules/fee.dmn");
    /** The demo's fee with 3 bps above the first million instead of 2: the test trade pays 800, not 700. */
    static final String FEE_800 = FEE.replace("(amount - 1000000) * 2)", "(amount - 1000000) * 3)");

    @Configuration
    public static class TopologyConfig {
        /**
         * Prices a trade ({@code country,market,amount,qty}) with the loaded fee rules; answers {@code <fee>|<status>}.
         * A rule that is not available sends the trade to the DLQ.
         */
        public static class PricingProcessor implements ExtendedProcessor<String, String, String, String> {
            private ExtendedProcessorContext<String, String, String, String> context;
            private DmnRulesStore rules;

            @Override
            public void init(ExtendedProcessorContext<String, String, String, String> context) {
                this.context = context;
                this.rules = context.getStateStore(RULES);
            }

            @Override
            public void process(Record<String, String> trade) {
                String[] fields = trade.value().split(",");
                Map<String, Object> variables = new LinkedHashMap<>();
                variables.put("country", fields[0]);
                variables.put("market", fields[1]);
                variables.put("amount", Long.parseLong(fields[2]));
                variables.put("qty", Long.parseLong(fields[3]));
                Evaluation fee = rules.evaluate("fee", "FeeCalculator", variables);
                Object feeAmount = fee.result().getSingleEntry();
                context.send(FEES, trade.withValue(feeAmount + "|" + rules.status()));
            }
        }

        @Bean
        public static KStreamInfraCustomizer.KStreamKSTopologyBuilder provideTopology() {
            return builder -> builder
                    .addProcessor(PricingProcessor::new)
                    .withSource(TRADES)
                    .withGlobalStores(RULES)
                    .withSink(FEES)
                    .withDLQ(DLQ, (failed, dlqContext, errorMessage, exception) -> failed.withValue(
                            exception instanceof DLQException dlq
                                    ? "dlq " + dlq.getKey() + " " + dlq.getSubKey() + ": " + errorMessage
                                    : "dlq " + errorMessage))
                    .done();
        }
    }

    /**
     * Kafka Streams does not leave its group on close: a restarted instance gets its tasks once the old member's
     * session has timed out, 45 s by default.
     */
    @DynamicPropertySource
    static void restartQuickly(DynamicPropertyRegistry registry) {
        registry.add("kafka.streams.session.timeout.ms", () -> "6000");
    }

    @Autowired
    StreamsBuilderFactoryBean streams;

    @Value("${spring.kafka.bootstrap-servers}")
    String bootstrapServers;

    final List<String> answers = new ArrayList<>();
    int trades;

    @Test
    void loadsEachFileAsItIsDeployed() {
        // Nothing deployed: the trade goes to the DLQ, keyed by the rule it needed.
        assertEquals(NOT_LOADED, price());

        // A release: the test trade pays 700.
        send(RULES_TOPIC, "fee", envelope(FEE, A, "v1.0.0", "dev"));
        awaitPrice("700|loaded from dmn-test-dev: fee v1.0.0 at aaaaaaa");

        // An aborted deploy is never read. A file deployed after it shows the store has read past it: had it read the
        // aborted record, fee would pay 800.
        abortedDeploy("fee", envelope(FEE_800, B, "v2.0.0", "dev"));
        send(RULES_TOPIC, "tax", envelope(FEE, A, "v1.0.0", "dev"));
        awaitPrice("700|loaded from dmn-test-dev: fee v1.0.0 at aaaaaaa, tax v1.0.0 at aaaaaaa");

        // What another tier deployed is refused, and stops fee: its trades go to the DLQ, saying why.
        send(RULES_TOPIC, "fee", envelope(FEE_800, C, "v2.0.0", "prod"));
        awaitPrice("dlq DMN_RULE_NOT_AVAILABLE fee: fee is not loaded, its last record at ccccccc was deployed by the "
                + "prod instance, and this is dev; loaded from dmn-test-dev: tax v1.0.0 at aaaaaaa; "
                + "refused: fee at ccccccc was deployed by the prod instance, and this is dev");
        assertTrue(answers.stream().noneMatch(answer -> answer.startsWith("800")),
                "the aborted and the prod deploy never priced a trade: " + answers);

        // A draft changes the fee and stops tax.
        send(RULES_TOPIC, "fee", envelope(FEE_800, D, null, "dev"));
        send(RULES_TOPIC, "tax", null);
        awaitPrice("800|loaded from dmn-test-dev: fee draft at ddddddd");

        // Restarted, the store reads the whole topic again and the first trade is priced by the draft. A health check
        // sees the same from outside the topology.
        streams.stop();
        streams.start();
        assertEquals("800|loaded from dmn-test-dev: fee draft at ddddddd", price());
        DmnRulesStore queried = streams.getKafkaStreams()
                .store(StoreQueryParameters.fromNameAndType(RULES.name(), DmnRulesStore.queryableStoreType()));
        assertEquals("loaded from dmn-test-dev: fee draft at ddddddd", queried.status());

        // Stopped, fee is no longer loaded: trades go to the DLQ again.
        send(RULES_TOPIC, "fee", null);
        awaitPrice(NOT_LOADED);
    }

    /**
     * Prices one test trade and waits for its answer: its fee, or its DLQ record.
     */
    String price() {
        String id = "trade-" + ++trades;
        send(TRADES, id, "US,NYSE,2000000,100");
        long until = System.currentTimeMillis() + DEFAULT_READ_TIMEOUT_SECONDS * 1000L;
        while (System.currentTimeMillis() < until) {
            for (Topic<String, String> out : List.of(FEES, DLQ)) {
                ConsumerRecord<String, String> answer = pollRecordFrom(out, 50);
                if (answer != null && id.equals(answer.key())) {
                    answers.add(answer.value());
                    return answer.value();
                }
            }
        }
        return fail("no answer for " + id);
    }

    /**
     * Prices test trades until one gets the expected answer: a deploy reaches the global store on its own time.
     */
    void awaitPrice(String expected) {
        long until = System.currentTimeMillis() + DEFAULT_READ_TIMEOUT_SECONDS * 1000L;
        while (System.currentTimeMillis() < until) {
            if (expected.equals(price())) {
                return;
            }
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }
        assertEquals(expected, answers.get(answers.size() - 1), "answers: " + answers);
    }

    /**
     * Writes a record the way camunda-eval deploys, in a transaction, and aborts it.
     */
    void abortedDeploy(String file, String envelope) {
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "camunda-eval-" + RULES_TOPIC.topic);
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(properties, new StringSerializer(), new StringSerializer())) {
            producer.initTransactions();
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(RULES_TOPIC.topic, file, envelope)).get();
            producer.abortTransaction();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    static String envelope(String dmnXml, String commit, String release, String env) {
        Map<String, Object> envelope = new LinkedHashMap<>();
        envelope.put("name", "fee");
        envelope.put("dmnXml", dmnXml);
        envelope.put("commit", commit);
        envelope.put("release", release);
        envelope.put("publishedAt", "2026-12-04T10:00:00Z");
        envelope.put("publishedBy", "alice");
        envelope.put("env", env);
        return new Gson().toJson(envelope);
    }

    static String resource(String path) {
        try (InputStream in = DmnRulesKafkaTest.class.getResourceAsStream(path)) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}
