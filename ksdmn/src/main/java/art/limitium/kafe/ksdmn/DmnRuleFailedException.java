package art.limitium.kafe.ksdmn;

import art.limitium.kafe.kscore.kstreamcore.dlq.DLQException;

/**
 * The engine could not evaluate a decision of a loaded file with the values given: an expression failed (a variable
 * missing, a value of a type it cannot take), or a table's hit policy refused the rules that matched.
 * <p>
 * Thrown out of a processor, it sends the incoming message to the processor's DLQ, keyed {@value #KEY} with the file as
 * sub key; the engine's exception is its cause. A processor without a DLQ fails instead.
 */
public class DmnRuleFailedException extends DLQException {
    /** DLQ key of every message a decision could not be evaluated for. */
    public static final String KEY = "DMN_RULE_FAILED";

    private final String file;
    private final String decision;

    public DmnRuleFailedException(String file, String decision, String message, Throwable cause) {
        super(message, cause, KEY, file);
        this.file = file;
        this.decision = decision;
    }

    /** @return the rule file evaluated */
    public String file() {
        return file;
    }

    /** @return the decision evaluated */
    public String decision() {
        return decision;
    }
}
