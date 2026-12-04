package art.limitium.kafe.ksdmn;

import limitium.art.camunda.evaluator.DmnEvaluator;
import limitium.art.camunda.evaluator.DmnEvaluator.DmnDecisionEvaluator;
import limitium.art.camunda.evaluator.Evaluation;

import javax.annotation.Nullable;
import java.util.Map;
import java.util.Set;

/**
 * One rule file as loaded: its decisions parsed and the version it was deployed at. Immutable, shared by every thread.
 */
public final class DmnRule {
    private final String file;
    private final String commit;
    @Nullable
    private final String release;
    @Nullable
    private final String publishedAt;
    @Nullable
    private final String publishedBy;
    private final Map<String, DmnDecisionEvaluator> decisions;

    private DmnRule(String file, DmnEnvelope envelope, Map<String, DmnDecisionEvaluator> decisions) {
        this.file = file;
        this.commit = envelope.commit;
        this.release = envelope.release;
        this.publishedAt = envelope.publishedAt;
        this.publishedBy = envelope.publishedBy;
        this.decisions = decisions;
    }

    /**
     * Parses a file's decisions. Refuses a file that is not FEEL throughout before anything of it is parsed.
     *
     * @throws RuntimeException when the file does not parse or uses an expression language other than FEEL
     */
    static DmnRule parse(DmnEvaluator evaluator, String file, DmnEnvelope envelope) {
        return new DmnRule(file, envelope, evaluator.loadDecisionsFromString(envelope.dmnXml));
    }

    /**
     * Evaluates one decision of the file; the decisions it requires in the same file run too.
     * <p>
     * No rule matching is an answer, not an error: {@link Evaluation#matched()} is false and the result list is empty.
     *
     * @param decision  decision id: {@code FeeCalculator}
     * @param variables values by the tables' input expression names; pass numbers as numbers, {@code null} for "no value"
     * @return what the decision gave and which rules matched
     * @throws DmnRuleNotAvailableException when the file has no such decision
     * @throws DmnRuleFailedException       when the engine cannot evaluate the decision with these values
     */
    public Evaluation evaluate(String decision, @Nullable Map<String, ?> variables) {
        DmnDecisionEvaluator evaluator = decisions.get(decision);
        if (evaluator == null) {
            throw new DmnRuleNotAvailableException(file, decision,
                    this + " has no decision " + decision + "; its decisions are " + decisions.keySet());
        }
        try {
            return evaluator.evaluate(variables);
        } catch (RuntimeException e) {
            throw new DmnRuleFailedException(file, decision, this + " could not evaluate " + decision + ": " + e.getMessage(), e);
        }
    }

    /** @return the rule file: {@code fee} */
    public String file() {
        return file;
    }

    /** @return the git commit the file is from */
    public String commit() {
        return commit;
    }

    /** @return the release tag deployed, or {@code null} for a draft */
    @Nullable
    public String release() {
        return release;
    }

    /** @return whether a draft runs rather than a release */
    public boolean draft() {
        return release == null;
    }

    /** @return when it was deployed, ISO-8601 UTC */
    @Nullable
    public String publishedAt() {
        return publishedAt;
    }

    /** @return who deployed it */
    @Nullable
    public String publishedBy() {
        return publishedBy;
    }

    /** @return the decision ids of the file */
    public Set<String> decisions() {
        return decisions.keySet();
    }

    /** @return the file and its version: {@code fee v1.0.0 at 8c2f9cd} */
    @Override
    public String toString() {
        return file + " " + (release != null ? release : "draft") + " at " + abbreviate(commit);
    }

    /** @return the file, its version and its deploy: {@code fee v1.0.0 at 8c2f9cd, published 2026-11-30T21:41:02Z by alice} */
    public String describe() {
        return this + ", published " + publishedAt + " by " + publishedBy;
    }

    static String abbreviate(String commit) {
        return commit.length() > 7 ? commit.substring(0, 7) : commit;
    }
}
