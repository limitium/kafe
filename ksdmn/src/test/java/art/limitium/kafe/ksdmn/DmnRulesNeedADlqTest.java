package art.limitium.kafe.ksdmn;

import art.limitium.kafe.kscore.KStreamApplication;
import art.limitium.kafe.kscore.kstreamcore.GlobalStore;
import art.limitium.kafe.kscore.kstreamcore.KStreamInfraCustomizer;
import art.limitium.kafe.kscore.kstreamcore.Topic;
import art.limitium.kafe.kscore.kstreamcore.processor.ExtendedProcessor;
import art.limitium.kafe.kscore.kstreamcore.processor.ExtendedProcessorContext;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.processor.api.Record;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * An application whose processor evaluates rules without a DLQ does not start: it would stop at the first rule that is
 * not available instead.
 */
class DmnRulesNeedADlqTest {
    static final Topic<String, String> TRADES = new Topic<>("test.in.trades", Serdes.String(), Serdes.String());
    static final Topic<String, String> FEES = new Topic<>("test.out.fees", Serdes.String(), Serdes.String());
    static final GlobalStore<String, String, DmnRulesStore> RULES = DmnRulesStore.globalStore("rules", "dmn-test-dev", "dev");

    static class Pricing implements ExtendedProcessor<String, String, String, String> {
        private ExtendedProcessorContext<String, String, String, String> context;
        private DmnRulesStore rules;

        @Override
        public void init(ExtendedProcessorContext<String, String, String, String> context) {
            this.context = context;
            this.rules = context.getStateStore(RULES);
        }

        @Override
        public void process(Record<String, String> trade) {
            context.send(FEES, trade.withValue(String.valueOf(rules.evaluate("fee", "FeeCalculator", null).result())));
        }
    }

    @Configuration
    static class NoDlq {
        @Bean
        static KStreamInfraCustomizer.KStreamKSTopologyBuilder topology() {
            return builder -> builder
                    .addProcessor(Pricing::new)
                    .withSource(TRADES)
                    .withGlobalStores(RULES)
                    .withSink(FEES)
                    .done();
        }
    }

    @Test
    void anApplicationThatEvaluatesRulesWithoutADlqDoesNotStart() {
        Exception e = assertThrows(Exception.class, () -> new SpringApplicationBuilder(KStreamApplication.class, NoDlq.class)
                .properties(
                        "spring.application.name=ksdmn-no-dlq",
                        "spring.kafka.bootstrap-servers=localhost:1",
                        "test.consumer.topics=unused")
                .run()
                .close());
        assertEquals("Processor DmnRulesNeedADlqTest$Pricing reads global store rules, which sends the messages it "
                + "cannot serve to the DLQ, and has no DLQ: add withDLQ to it", rootCause(e).getMessage());
    }

    static Throwable rootCause(Throwable e) {
        while (e.getCause() != null) {
            e = e.getCause();
        }
        return e;
    }
}
