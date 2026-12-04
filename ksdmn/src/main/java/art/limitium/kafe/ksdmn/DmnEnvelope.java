package art.limitium.kafe.ksdmn;

/**
 * One rule file as camunda-eval deploys it: the value of a record on an application's rules topic, as UTF-8 JSON.
 * The record's key is the file's name. Fields this class does not know are ignored, as the envelope may gain fields.
 */
public class DmnEnvelope {
    /** The rule file, the same as the record's key: {@code fee} is {@code dmn/fee.dmn}. */
    public String name;
    /** The DMN file itself, as it is at {@link #commit}. */
    public String dmnXml;
    /** The git commit the file is from. Every file of one deploy has the same one. */
    public String commit;
    /** The release tag deployed ({@code v1.0.0}), or {@code null} for a draft. */
    public String release;
    /** The release branch of the tag ({@code release/1.0}), or for a draft the branch its work space targets. */
    public String line;
    /** For a draft: the work space it came from. */
    public String workspace;
    /** For a draft: the work space's owner. */
    public String owner;
    /** For a draft: what it was started from. */
    public String baseline;
    /** For a draft: the release tag it displaced. */
    public String replaces;
    /** When it was deployed, ISO-8601 UTC. Every file of one deploy has the same value. */
    public String publishedAt;
    /** Who deployed it. */
    public String publishedBy;
    /** The tier whose camunda-eval instance deployed it. */
    public String env;
}
