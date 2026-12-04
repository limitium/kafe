package art.limitium.kafe.ksdmn;

import art.limitium.kafe.kscore.kstreamcore.dlq.DLQException;

import javax.annotation.Nullable;

/**
 * The rule asked for is not available: its file is not loaded (never deployed, stopped, or its last record was
 * refused), or the loaded version has no such decision.
 * <p>
 * Thrown out of a processor, it sends the incoming message to the processor's DLQ, keyed {@value #KEY} with the file as
 * sub key, so the messages that wait for a file can be found and replayed once it is deployed. A processor without a
 * DLQ fails instead.
 */
public class DmnRuleNotAvailableException extends DLQException {
    /** DLQ key of every message failed for a rule that is not available. */
    public static final String KEY = "DMN_RULE_NOT_AVAILABLE";

    private final String file;
    @Nullable
    private final String decision;

    public DmnRuleNotAvailableException(String file, @Nullable String decision, String message) {
        super(message, KEY, file);
        this.file = file;
        this.decision = decision;
    }

    /** @return the rule file asked for */
    public String file() {
        return file;
    }

    /** @return the decision asked for, or {@code null} when only the file was */
    @Nullable
    public String decision() {
        return decision;
    }
}
