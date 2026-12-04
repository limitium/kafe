package art.limitium.kafe.ksdmn;

import art.limitium.kafe.kscore.kstreamcore.GlobalStore;
import art.limitium.kafe.kscore.kstreamcore.KSTopology;
import art.limitium.kafe.kscore.kstreamcore.Topic;
import com.google.gson.Gson;
import com.google.gson.JsonParseException;
import limitium.art.camunda.evaluator.DmnEvaluator;
import limitium.art.camunda.evaluator.Evaluation;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.processor.StateStore;
import org.apache.kafka.streams.processor.StateStoreContext;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.QueryableStoreType;
import org.apache.kafka.streams.state.StoreBuilder;
import org.apache.kafka.streams.state.internals.StateStoreProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * Global in-memory store of the DMN rules an application runs, read from the topic camunda-eval deploys them to
 * ({@code dmn-<application>-<tier>}).
 *
 * <h2>What it runs</h2>
 * The topic holds one record per rule file, keyed by the file's name, valued by a {@link DmnEnvelope}; a record
 * without a value stops the file. Each file runs the version its last record deployed, loaded as that record comes:
 * files are eventually consistent with the topic and with each other, never switched together. A last record that
 * cannot be loaded leaves its file not loaded, and {@link #refused()} says why:
 * <ul>
 *     <li>it does not read as an envelope,</li>
 *     <li>another tier's camunda-eval instance deployed it,</li>
 *     <li>its decisions do not parse, or use an expression language other than FEEL.</li>
 * </ul>
 * A refused file does not keep the version it ran before. Compaction keeps only a file's last record, so an instance
 * started later could not load that version, and instances would run different rules on different partitions. The
 * same topic gives every instance the same rules; a redeploy fixes a refused file.
 *
 * A draft is a version deployed from a camunda-eval work space instead of a release tag, to try rules before they are
 * released: {@code release} is {@code null}, and {@code workspace}, {@code owner}, {@code baseline} and {@code replaces}
 * say where it came from. It runs like a release; "put back" redeploys the release it displaced.
 *
 * <h2>Using it</h2>
 * <pre>{@code
 * GlobalStore<String, String, DmnRulesStore> rules = DmnRulesStore.globalStore("rules", rulesTopic, tier);
 * topology.addProcessor(() -> new Pricing(rules))
 *         .withSource(TRADES)
 *         .withGlobalStores(rules)
 *         .withSink(FEES)
 *         .withDLQ(DLQ, transformer)
 *         .done();
 *
 * // in Pricing
 * DmnRulesStore store = context.getStateStore(rules);
 * Evaluation fee = store.evaluate("fee", "FeeCalculator", trade);
 * }</pre>
 * {@link #evaluate} takes the file's current version on every call; to evaluate several decisions of one file at one
 * version, take it once with {@link #rule(String)}.
 * <p>
 * A rule that is not available throws {@link DmnRuleNotAvailableException}, a decision the engine cannot evaluate
 * {@link DmnRuleFailedException}. Both are {@link art.limitium.kafe.kscore.kstreamcore.dlq.DLQException}s: thrown out of
 * the processor, they send the message to its DLQ, keyed by what failed and by the file. So the store requires a DLQ:
 * the topology does not build while a processor declares the store without one, and a processor that reads it without
 * declaring it fails its init. Either way the application stops at startup, not at the first rule that is missing.
 * <p>
 * Every change is logged at INFO with what is loaded after it, every refusal at ERROR. {@link #status()} says the
 * same for a health check, which queries the store from outside the topology with {@link #queryableStoreType()}.
 *
 * <h2>Assumptions</h2>
 * <ul>
 *     <li><b>The topic exists before the application starts</b>, compacted, with one partition, and the application
 *     may read it. camunda-eval never creates it; without it Kafka Streams does not start.</li>
 *     <li><b>{@code topic} and {@code tier} agree.</b> A record whose {@code env} is not exactly {@code tier} is
 *     refused, so another tier's topic loads nothing, and the startup log says so for every file.</li>
 *     <li><b>Drafts run on every tier</b>, prod included: camunda-eval's prod instance never deploys one, so a draft on
 *     prod means a topic is wired wrong.</li>
 *     <li><b>Startup reads the whole topic before anything is processed.</b> Kafka Streams restores its global stores
 *     before it starts the stream threads, through the updater ({@code Topology.addGlobalStore} restores by
 *     reprocessing), so {@code KafkaStreams.start()}, and the Spring context with it, waits until the topic is read and
 *     its files parsed.</li>
 *     <li><b>The global thread calls {@link #flush()} once restore has read the topic to its end</b>, before the stream
 *     threads start. That is Kafka Streams' internal behaviour ({@code GlobalStateUpdateTask.initialize}, 4.2), not its
 *     API. Until then the store keeps the last record of each file, then parses them all, so an older version further
 *     back is never parsed nor run. {@code DmnRulesKafkaTest} fails if an upgrade changes it: after its restart, the
 *     first trade would go to the DLQ.</li>
 *     <li><b>Only committed records are read</b>, so an aborted deploy is never loaded. kscore runs exactly-once, which
 *     makes the global consumer read committed; setting {@code global.consumer.isolation.level=read_uncommitted} would
 *     load aborted deploys.</li>
 *     <li><b>Rules change outside the processing transaction.</b> A message processed again after a failure may be
 *     evaluated against a newer version than the first time.</li>
 *     <li><b>Nothing is persisted</b>: no changelog, no checkpoint, every start reads the topic again into a store that
 *     {@link #init} starts empty. Memory holds one parsed version per file, and on startup one record per file.</li>
 *     <li><b>Keys and values are UTF-8 strings.</b> A record without a key is ignored, so are envelope fields this does
 *     not know.</li>
 *     <li><b>One parsed rule serves every stream thread at once</b>, which camunda-eval's evaluator is built and tested
 *     for.</li>
 * </ul>
 */
public class DmnRulesStore implements StateStore {
    private static final Logger logger = LoggerFactory.getLogger(DmnRulesStore.class);
    private static final Gson GSON = new Gson();

    private final String name;
    private final String topic;
    private final String tier;

    // Written on the global thread, under the store's lock: a health check may call flush() meanwhile.
    private Map<String, Pending> lastOnStartup = new TreeMap<>(); // file -> its last record, until the topic is read to its end
    private DmnEvaluator evaluator;

    // Read by every stream thread: immutable, replaced whole on every change.
    private volatile State state = State.EMPTY;
    private volatile boolean open;

    DmnRulesStore(String name, String topic, String tier) {
        this.name = name;
        this.topic = topic;
        this.tier = tier;
    }

    /**
     * Defines the global store of one application's rules.
     *
     * @param name  store name, to get the store in a processor
     * @param topic the application's rules topic on this tier: {@code dmn-emea-street-prod}
     * @param tier  the tier this runs in ({@code dev}, {@code stg}, {@code prod}); records another tier's instance deployed are refused
     * @return global store definition, for {@link KSTopology.ProcessorDefinition#withGlobalStores(GlobalStore[])} of
     * every processor that evaluates rules. It requires a DLQ: rules that are not available fail messages into it
     */
    public static GlobalStore<String, String, DmnRulesStore> globalStore(@Nonnull String name, @Nonnull String topic, @Nonnull String tier) {
        return new GlobalStore<>(
                new Builder(name, topic, tier),
                new Topic<>(topic, Serdes.String(), Serdes.String()),
                () -> new Updater(name),
                true);
    }

    /**
     * Type to query the store from outside the topology, for a health check:
     * {@code kafkaStreams.store(StoreQueryParameters.fromNameAndType("rules", DmnRulesStore.queryableStoreType())).status()}.
     */
    public static QueryableStoreType<DmnRulesStore> queryableStoreType() {
        return QUERYABLE;
    }

    /**
     * Evaluates one decision of a loaded file, at the file's current version; the decisions it requires in the same
     * file run too.
     *
     * @param file      rule file, the record key on the rules topic: {@code fee}
     * @param decision  decision id in the file: {@code FeeCalculator}
     * @param variables values by the tables' input expression names; pass numbers as numbers, {@code null} for "no value"
     * @return what the decision gave and which rules matched; no rule matching is {@link Evaluation#matched()} false
     * @throws DmnRuleNotAvailableException when the file is not loaded or has no such decision
     * @throws DmnRuleFailedException       when the engine cannot evaluate the decision with these values
     */
    public Evaluation evaluate(String file, String decision, @Nullable Map<String, ?> variables) {
        return rule(file, decision).evaluate(decision, variables);
    }

    /**
     * Takes a file at its current version, to evaluate several of its decisions at that one version.
     *
     * @param file rule file
     * @return the file as loaded
     * @throws DmnRuleNotAvailableException when the file is not loaded
     */
    public DmnRule rule(String file) {
        return rule(file, null);
    }

    /**
     * @param file rule file
     * @return the file as loaded, or empty when it is not
     */
    public Optional<DmnRule> find(String file) {
        return Optional.ofNullable(state.loaded.get(file));
    }

    /**
     * @return every loaded file by name, with its version
     */
    public Map<String, DmnRule> loaded() {
        return state.loaded;
    }

    /**
     * @return files whose last record was not loaded, with why
     */
    public Map<String, String> refused() {
        return state.refused;
    }

    /**
     * @return what is loaded and refused, for health and logs:
     * {@code loaded from dmn-x-prod: fee v1.0.0 at 8c2f9cd; refused: tax at 1234567 does not parse: ...}
     */
    public String status() {
        return status(state);
    }

    private DmnRule rule(String file, @Nullable String decision) {
        State state = this.state;
        DmnRule rule = state.loaded.get(file);
        if (rule == null) {
            String why = state.refused.get(file);
            throw new DmnRuleNotAvailableException(file, decision,
                    file + " is not loaded" + (why != null ? ", its last record " + why : "") + "; " + status(state));
        }
        return rule;
    }

    private String status(State state) {
        String status = state.loaded.isEmpty()
                ? "nothing loaded from " + topic
                : "loaded from " + topic + ": " + state.loaded.values().stream().map(DmnRule::toString).collect(Collectors.joining(", "));
        if (!state.refused.isEmpty()) {
            status += "; refused: " + state.refused.entrySet().stream()
                    .map(e -> e.getKey() + " " + e.getValue())
                    .collect(Collectors.joining(", "));
        }
        return status;
    }

    /**
     * Takes one record of the topic. Global thread.
     *
     * @param file  record key
     * @param value record value, {@code null} for a stopped file
     * @param where record position, for the log
     */
    synchronized void fold(@Nullable String file, @Nullable String value, String where) {
        if (file == null) {
            logger.warn("{}: ignored a record without key ({})", name, where);
            return;
        }
        if (lastOnStartup != null) {
            lastOnStartup.put(file, new Pending(value, where));
            return;
        }
        String change = apply(file, value, where);
        if (change != null) {
            logger.info("{}: {}; {}", name, change, status());
        }
    }

    /**
     * Loads, refuses or stops one file. Global thread.
     *
     * @return what changed for the log, or {@code null} when a refusal was logged already or nothing changed
     */
    @Nullable
    private String apply(String file, @Nullable String value, String where) {
        State state = this.state;
        DmnRule was = state.loaded.get(file);
        if (value == null) {
            boolean wasRefused = state.refused.containsKey(file);
            this.state = new State(without(state.loaded, file), without(state.refused, file));
            return was != null ? "stopped " + was : wasRefused ? "stopped " + file : null;
        }
        DmnEnvelope envelope;
        try {
            envelope = GSON.fromJson(value, DmnEnvelope.class);
        } catch (JsonParseException e) {
            return refuse(file, was, where, "is not an envelope: " + e.getMessage());
        }
        if (envelope == null || envelope.dmnXml == null || envelope.commit == null) {
            return refuse(file, was, where, "is not an envelope: no " + (envelope == null ? "value" : envelope.dmnXml == null ? "dmnXml" : "commit"));
        }
        String version = "at " + DmnRule.abbreviate(envelope.commit);
        if (!tier.equals(envelope.env)) {
            return refuse(file, was, where, version + " was deployed by the " + envelope.env + " instance, and this is " + tier);
        }
        DmnRule rule;
        try {
            rule = DmnRule.parse(evaluator(), file, envelope);
        } catch (RuntimeException | StackOverflowError e) {
            // A file the engine cannot take is refused: failing here would stop every instance on every start.
            return refuse(file, was, where, version + " does not parse: " + (e.getMessage() != null ? e.getMessage() : e.toString()));
        }
        this.state = new State(with(state.loaded, file, rule), without(state.refused, file));
        return "loaded " + rule.describe() + (was != null ? ", was " + was.toString().substring(file.length() + 1) : "");
    }

    @Nullable
    private String refuse(String file, @Nullable DmnRule was, String where, String why) {
        State state = this.state;
        this.state = new State(without(state.loaded, file), with(state.refused, file, why));
        logger.error("{}: refused {} {} ({}); {}, messages that need it go to the DLQ; {}", name, file, why, where,
                was != null ? "stopped " + was : file + " is not loaded", status());
        return null;
    }

    private DmnEvaluator evaluator() {
        if (evaluator == null) {
            evaluator = new DmnEvaluator();
        }
        return evaluator;
    }

    private static <V> Map<String, V> with(Map<String, V> map, String key, V value) {
        Map<String, V> copy = new TreeMap<>(map);
        copy.put(key, value);
        return Collections.unmodifiableMap(copy);
    }

    private static <V> Map<String, V> without(Map<String, V> map, String key) {
        if (!map.containsKey(key)) {
            return map;
        }
        Map<String, V> copy = new TreeMap<>(map);
        copy.remove(key);
        return Collections.unmodifiableMap(copy);
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public synchronized void init(StateStoreContext context, StateStore root) {
        lastOnStartup = new TreeMap<>();
        state = State.EMPTY;
        // Kafka Streams rebuilds a global store with an updater through the updater; this callback takes the records
        // the same way in case it restores raw records instead.
        context.register(root, (key, value) -> fold(utf8(key), utf8(value), "restore"));
        open = true;
    }

    /**
     * The global thread calls it first once it has read the topic to its end on startup, before any stream thread
     * processes: the last record of each file is loaded then, and what is loaded logged. Later calls change nothing,
     * as records are loaded as they come.
     */
    @Override
    public synchronized void flush() {
        if (lastOnStartup == null) {
            return;
        }
        Map<String, Pending> last = lastOnStartup;
        lastOnStartup = null;
        last.forEach((file, record) -> apply(file, record.value(), record.where()));
        State state = this.state;
        logger.info("{}: read {} to its end, {}{}", name, topic,
                state.loaded.isEmpty() ? "nothing loaded" : "loaded " + state.loaded.values().stream().map(DmnRule::describe).collect(Collectors.joining("; ")),
                state.refused.isEmpty() ? "" : "; refused " + String.join(", ", state.refused.keySet()));
    }

    @Override
    public void close() {
        open = false;
    }

    @Override
    public boolean persistent() {
        return false;
    }

    @Override
    public boolean isOpen() {
        return open;
    }

    @Nullable
    private static String utf8(@Nullable byte[] bytes) {
        return bytes == null ? null : new String(bytes, StandardCharsets.UTF_8);
    }

    /** What runs: loaded files and refused ones, never both for one file. */
    private record State(Map<String, DmnRule> loaded, Map<String, String> refused) {
        static final State EMPTY = new State(Map.of(), Map.of());
    }

    /** A file's last record read on startup, not loaded yet. */
    private record Pending(@Nullable String value, String where) {
    }

    private static final QueryableStoreType<DmnRulesStore> QUERYABLE = new QueryableStoreType<>() {
        @Override
        public boolean accepts(StateStore stateStore) {
            return stateStore instanceof DmnRulesStore;
        }

        @Override
        public DmnRulesStore create(StateStoreProvider provider, String storeName) {
            List<DmnRulesStore> stores = provider.stores(storeName, this);
            if (stores.isEmpty()) {
                throw new InvalidStateStoreException("no DMN rules store " + storeName);
            }
            return stores.get(0);
        }
    };

    /**
     * Writes every record of the rules topic into the store. Runs on the global thread.
     */
    static class Updater implements Processor<String, String, Void, Void> {
        private final String storeName;
        private ProcessorContext<Void, Void> context;
        private DmnRulesStore store;

        Updater(String storeName) {
            this.storeName = storeName;
        }

        @Override
        public void init(ProcessorContext<Void, Void> context) {
            this.context = context;
            this.store = context.getStateStore(storeName);
        }

        @Override
        public void process(Record<String, String> record) {
            String where = context.recordMetadata()
                    .map(m -> "offset " + m.offset() + " of " + m.topic() + "-" + m.partition())
                    .orElse("unknown offset");
            store.fold(record.key(), record.value(), where);
        }
    }

    /**
     * Builds the store. A global store has no changelog and no cache: its topic is its log.
     */
    static class Builder implements StoreBuilder<DmnRulesStore> {
        private final String name;
        private final String topic;
        private final String tier;

        Builder(String name, String topic, String tier) {
            this.name = name;
            this.topic = topic;
            this.tier = tier;
        }

        @Override
        public StoreBuilder<DmnRulesStore> withCachingEnabled() {
            return this;
        }

        @Override
        public StoreBuilder<DmnRulesStore> withCachingDisabled() {
            return this;
        }

        @Override
        public StoreBuilder<DmnRulesStore> withLoggingEnabled(Map<String, String> config) {
            throw new UnsupportedOperationException("a global store has no changelog: " + topic + " is its log");
        }

        @Override
        public StoreBuilder<DmnRulesStore> withLoggingDisabled() {
            return this;
        }

        @Override
        public DmnRulesStore build() {
            return new DmnRulesStore(name, topic, tier);
        }

        @Override
        public Map<String, String> logConfig() {
            return Map.of();
        }

        @Override
        public boolean loggingEnabled() {
            return false;
        }

        @Override
        public String name() {
            return name;
        }
    }
}
