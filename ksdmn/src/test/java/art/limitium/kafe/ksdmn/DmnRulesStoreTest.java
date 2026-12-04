package art.limitium.kafe.ksdmn;

import com.google.gson.Gson;
import limitium.art.camunda.evaluator.Evaluation;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What the store loads from the records of its topic, without Kafka.
 */
class DmnRulesStoreTest {
    static final String TOPIC = "dmn-test-dev";
    static final String A = "aaaaaaa000000000000000000000000000000000";
    static final String B = "bbbbbbb000000000000000000000000000000000";
    static final String FEE = resource("/rules/fee.dmn");
    /** The demo's fee with 3 bps above the first million instead of 2: the test trade pays 800, not 700. */
    static final String FEE_800 = FEE.replace("(amount - 1000000) * 2)", "(amount - 1000000) * 3)");
    static final String FEE_JS = FEE.replace("<inputEntry id=\"FeeCode_r1_c\">",
            "<inputEntry id=\"FeeCode_r1_c\" expressionLanguage=\"javascript\">");

    final DmnRulesStore store = new DmnRulesStore("rules", TOPIC, "dev");

    @Test
    void loadsTheLastRecordOfEachFileOnceTheTopicIsReadToItsEnd() {
        store.fold("fee", envelope(FEE, A, "v1.0.0", "dev"), "test");
        store.fold("fee", envelope(FEE_800, B, "v2.0.0", "dev"), "test");
        store.fold("tax", envelope(FEE, A, "v1.0.0", "dev"), "test");
        store.fold("tax", null, "test");
        assertTrue(store.loaded().isEmpty(), "nothing is loaded while the topic is read");

        store.flush();
        assertEquals(Set.of("fee"), store.loaded().keySet());
        assertEquals(B, store.rule("fee").commit());
        assertEquals("loaded from dmn-test-dev: fee v2.0.0 at bbbbbbb", store.status());

        Map<String, DmnRule> loaded = store.loaded();
        store.flush();
        assertSame(loaded, store.loaded(), "a later flush changes nothing");
    }

    @Test
    void loadsAFileAndEvaluatesAgainstIt() {
        store.flush();
        assertEquals("nothing loaded from dmn-test-dev", store.status());

        store.fold("fee", envelope(FEE, A, "v1.0.0", "dev"), "test");

        DmnRule fee = store.rule("fee");
        assertEquals("fee", fee.file());
        assertEquals(A, fee.commit());
        assertEquals("v1.0.0", fee.release());
        assertFalse(fee.draft());
        assertEquals("2026-12-04T10:00:00Z", fee.publishedAt());
        assertEquals("alice", fee.publishedBy());
        assertEquals(Set.of("FeeCode", "FeeCalculator"), fee.decisions());
        assertEquals("fee v1.0.0 at aaaaaaa, published 2026-12-04T10:00:00Z by alice", fee.describe());
        assertEquals("loaded from dmn-test-dev: fee v1.0.0 at aaaaaaa", store.status());

        Evaluation evaluation = store.evaluate("fee", "FeeCalculator", trade());
        assertTrue(evaluation.matched());
        assertEquals("700", feeOf(evaluation));
        assertEquals(Map.of("feeCode", "US-LRG", "feeCalculatorId", "TIERED"), evaluation.resultsOf("FeeCode").get(0));
    }

    @Test
    void loadsEachFileAsItsRecordComes() {
        store.flush();
        store.fold("fee", envelope(FEE, A, "v1.0.0", "dev"), "test");
        store.fold("tax", envelope(FEE, A, "v1.0.0", "dev"), "test");

        store.fold("fee", envelope(FEE_800, B, null, "dev"), "test");
        assertEquals("800", feeOf(store.evaluate("fee", "FeeCalculator", trade())));
        assertEquals("loaded from dmn-test-dev: fee draft at bbbbbbb, tax v1.0.0 at aaaaaaa", store.status(),
                "files are eventually consistent, each at its own version");
    }

    @Test
    void stopsAFile() {
        store.flush();
        store.fold("fee", envelope(FEE, A, "v1.0.0", "dev"), "test");

        store.fold("fee", null, "test");
        assertTrue(store.find("fee").isEmpty());
        DmnRuleNotAvailableException e = assertThrows(DmnRuleNotAvailableException.class, () -> store.evaluate("fee", "FeeCalculator", trade()));
        assertEquals("fee is not loaded; nothing loaded from dmn-test-dev", e.getMessage());
    }

    @Test
    void refusesWhatAnotherTierDeployedAndStopsTheFile() {
        store.flush();
        store.fold("fee", envelope(FEE, A, "v1.0.0", "dev"), "test");
        store.fold("tax", envelope(FEE, A, "v1.0.0", "dev"), "test");

        store.fold("fee", envelope(FEE_800, B, "v2.0.0", "prod"), "test");
        assertTrue(store.find("fee").isEmpty(), "the last record decides: the version before it is not run");
        assertEquals("loaded from dmn-test-dev: tax v1.0.0 at aaaaaaa; "
                + "refused: fee at bbbbbbb was deployed by the prod instance, and this is dev", store.status());

        store.fold("fee", envelope(FEE_800, B, "v2.0.0", "dev"), "test");
        assertEquals(B, store.rule("fee").commit());
        assertTrue(store.refused().isEmpty());
    }

    @Test
    void anInstanceStartedLaterRunsWhatARunningOneRuns() {
        DmnRulesStore running = new DmnRulesStore("rules", TOPIC, "dev");
        running.flush();
        DmnRulesStore startedLater = new DmnRulesStore("rules", TOPIC, "dev");
        String[][] topic = {
                {"fee", envelope(FEE, A, "v1.0.0", "dev")},
                {"tax", envelope(FEE, A, "v1.0.0", "dev")},
                {"fee", envelope(FEE_800, B, "v2.0.0", "prod")},
                {"vat", envelope(FEE, A, "v1.0.0", "dev")},
                {"vat", envelope(FEE_JS, B, "v2.0.0", "dev")},
                {"tax", envelope(FEE_800, B, null, "dev")},
        };
        for (String[] record : topic) {
            running.fold(record[0], record[1], "test");
            startedLater.fold(record[0], record[1], "test");
        }
        startedLater.flush();

        assertEquals(running.status(), startedLater.status());
        assertEquals(Set.of("tax"), startedLater.loaded().keySet());
        assertEquals(Set.of("fee", "vat"), startedLater.refused().keySet());
    }

    @Test
    void refusesRecordsThatAreNotEnvelopes() {
        store.flush();
        store.fold("fee", envelope(FEE, A, "v1.0.0", "dev"), "test");

        store.fold("fee", "{not json", "test");
        assertTrue(store.find("fee").isEmpty());
        assertTrue(store.refused().get("fee").startsWith("is not an envelope: "), store.status());

        store.fold("fee", "{\"name\":\"fee\",\"commit\":\"" + B + "\"}", "test");
        assertEquals("is not an envelope: no dmnXml", store.refused().get("fee"));

        store.fold("tax", "{not json", "test");
        DmnRuleNotAvailableException e = assertThrows(DmnRuleNotAvailableException.class, () -> store.evaluate("tax", "Tax", trade()));
        assertTrue(e.getMessage().startsWith("tax is not loaded, its last record is not an envelope: "), e.getMessage());
    }

    @Test
    void refusesAFileThatIsNotFeelThroughout() {
        store.flush();
        store.fold("fee", envelope(FEE, A, "v1.0.0", "dev"), "test");

        store.fold("fee", envelope(FEE_JS, B, "v2.0.0", "dev"), "test");
        assertTrue(store.find("fee").isEmpty());
        assertTrue(store.refused().get("fee").startsWith("at bbbbbbb does not parse: only FEEL expressions are allowed"), store.status());
    }

    @Test
    void ignoresRecordsWithoutKeyAndFieldsItDoesNotKnow() {
        store.flush();
        store.fold(null, envelope(FEE_800, B, "v2.0.0", "dev"), "test");
        store.fold("fee", envelope(FEE, A, null, "dev").replaceFirst("\\{", "{\"addedLater\":{\"x\":1},"), "test");

        assertEquals(Set.of("fee"), store.loaded().keySet());
        assertTrue(store.rule("fee").draft());
        assertEquals("loaded from dmn-test-dev: fee draft at aaaaaaa", store.status());
    }

    @Test
    void aRuleThatIsNotAvailableGoesToTheDlq() {
        store.flush();
        store.fold("fee", envelope(FEE, A, "v1.0.0", "dev"), "test");

        DmnRuleNotAvailableException noFile = assertThrows(DmnRuleNotAvailableException.class,
                () -> store.evaluate("tax", "Tax", trade()));
        assertEquals("tax is not loaded; loaded from dmn-test-dev: fee v1.0.0 at aaaaaaa", noFile.getMessage());
        assertEquals("DMN_RULE_NOT_AVAILABLE", noFile.getKey());
        assertEquals("tax", noFile.getSubKey());
        assertEquals("Tax", noFile.decision());
        assertThrows(DmnRuleNotAvailableException.class, () -> store.rule("tax"));

        DmnRuleNotAvailableException noDecision = assertThrows(DmnRuleNotAvailableException.class,
                () -> store.evaluate("fee", "Missing", trade()));
        assertEquals("fee v1.0.0 at aaaaaaa has no decision Missing; its decisions are [FeeCalculator, FeeCode]", noDecision.getMessage());
        assertEquals("DMN_RULE_NOT_AVAILABLE", noDecision.getKey());
        assertEquals("fee", noDecision.getSubKey());
    }

    @Test
    void aDecisionTheEngineCannotEvaluateGoesToTheDlq() {
        store.flush();
        store.fold("fee", envelope(FEE, A, "v1.0.0", "dev"), "test");
        Map<String, Object> noCountry = trade();
        noCountry.remove("country");

        DmnRuleFailedException e = assertThrows(DmnRuleFailedException.class,
                () -> store.evaluate("fee", "FeeCalculator", noCountry));
        assertTrue(e.getMessage().startsWith("fee v1.0.0 at aaaaaaa could not evaluate FeeCalculator: "), e.getMessage());
        assertEquals("DMN_RULE_FAILED", e.getKey());
        assertEquals("fee", e.getSubKey());
        assertNotNull(e.getCause());
    }

    static String feeOf(Evaluation evaluation) {
        Object fee = evaluation.result().getSingleEntry();
        return String.valueOf(fee);
    }

    static Map<String, Object> trade() {
        Map<String, Object> trade = new LinkedHashMap<>();
        trade.put("country", "US");
        trade.put("market", "NYSE");
        trade.put("amount", 2_000_000L);
        trade.put("qty", 100L);
        return trade;
    }

    static String envelope(String dmnXml, String commit, String release, String env) {
        Map<String, Object> envelope = new LinkedHashMap<>();
        envelope.put("name", "fee");
        envelope.put("dmnXml", dmnXml);
        envelope.put("commit", commit);
        envelope.put("release", release);
        envelope.put("line", "release/1.0");
        envelope.put("publishedAt", "2026-12-04T10:00:00Z");
        envelope.put("publishedBy", "alice");
        envelope.put("env", env);
        return new Gson().toJson(envelope);
    }

    static String resource(String path) {
        try (InputStream in = DmnRulesStoreTest.class.getResourceAsStream(path)) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}
