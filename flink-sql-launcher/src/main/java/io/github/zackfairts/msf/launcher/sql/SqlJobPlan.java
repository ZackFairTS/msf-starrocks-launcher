package io.github.zackfairts.msf.launcher.sql;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.FallbackKey;

/**
 * Classifies the statements of a script into the steps the launcher performs, in script order.
 *
 * <ul>
 *   <li>{@code SET 'k' = 'v'} / {@code RESET 'k'}: job configuration. All INSERTs run as one job
 *       with one configuration, so SET and RESET must come before the first INSERT; one that
 *       comes later is rejected rather than silently applied to the INSERTs above it as well.
 *       Only planner and job options are accepted: the {@code table.*} options that Flink 1.20
 *       defines (see {@link #tableKeys()}), {@code pipeline.name} and a few more (see
 *       {@link #ALLOWED_KEYS}). Keys that MSF manages (checkpointing, state backend, restart
 *       strategy, parallelism, how and where the job is submitted) are rejected, because MSF
 *       would ignore them or they would override the application configuration behind its back;
 *       unknown keys, including misspelt {@code table.*} keys, are rejected because open-source
 *       Flink would ignore them.
 *   <li>{@code INSERT ...}: all of them go into one statement set, so the script becomes exactly
 *       one Flink job, which is what an MSF application runs. Each INSERT is planned where it
 *       stands, against the tables, views and options defined above it.
 *   <li>{@code BEGIN STATEMENT SET} / {@code EXECUTE STATEMENT SET BEGIN} / {@code END}: accepted
 *       and ignored, since every INSERT is already in one statement set.
 *   <li>{@code CREATE}, {@code DROP}, {@code ALTER}, {@code USE}, {@code LOAD}, {@code UNLOAD}:
 *       executed where they stand.
 *   <li>Everything else is rejected: queries ({@code SELECT}, {@code SHOW}, ...) have no meaning
 *       in a deployed job, and statements that start a job of their own
 *       ({@code CREATE TABLE ... AS SELECT}, materialized tables, {@code EXECUTE PLAN},
 *       {@code CALL}, ...) would add a second job to the application.
 * </ul>
 */
final class SqlJobPlan {
    private static final Pattern STATEMENT_SET_BEGIN =
            Pattern.compile("(?is)^(?:EXECUTE\\s+STATEMENT\\s+SET\\s+BEGIN|BEGIN\\s+STATEMENT\\s+SET)\\b\\s*");
    private static final Pattern EXECUTE_INSERT = Pattern.compile("(?is)^EXECUTE\\s+(?=INSERT\\b)");
    private static final Pattern TABLE_DEFINITION = Pattern.compile(
            "(?is)^(?:CREATE\\s+(?:OR\\s+REPLACE\\s+)?(?:TEMPORARY\\s+)?TABLE|REPLACE\\s+TABLE)\\b");
    private static final Pattern MATERIALIZED_TABLE =
            Pattern.compile("(?is)^(?:CREATE|ALTER)\\s+(?:OR\\s+ALTER\\s+)?MATERIALIZED\\s+TABLE\\b");
    /** Rejected with the "configure it in the application" message. */
    private static final String[] MANAGED_PREFIXES = {
        "execution.checkpointing.", "state.", "restart-strategy", "execution.savepoint", "execution.state-recovery.",
        "jobmanager.", "taskmanager.", "high-availability", "parallelism."
    };
    private static final Set<String> MANAGED_KEYS = Set.of(
            "pipeline.max-parallelism", "table.exec.resource.default-parallelism", "execution.target",
            "execution.attached", "pipeline.jars", "pipeline.classpaths", "table.dml-sync");
    /** Accepted besides {@code table.*}: the Flink 1.20 names and the deprecated names they replaced. */
    static final Set<String> ALLOWED_KEYS = Set.of(
            "pipeline.name", "pipeline.object-reuse", "pipeline.auto-watermark-interval",
            "pipeline.operator-chaining.enabled", "pipeline.operator-chaining",
            "execution.buffer-timeout.interval", "execution.buffer-timeout.enabled", "execution.buffer-timeout",
            "execution.runtime-mode");
    /**
     * {@code table.*} options that the planner defines outside the three public option classes.
     * The planner runs in its own class loader, so they cannot be collected by reflection.
     */
    private static final Set<String> PLANNER_KEYS = Set.of(
            "table.exec.emit.allow-lateness", "table.exec.emit.early-fire.enabled", "table.exec.emit.early-fire.delay",
            "table.exec.emit.late-fire.enabled", "table.exec.emit.late-fire.delay",
            "table.exec.dynamic-filtering.threshold", "table.exec.range-sort.enabled",
            "table.optimizer.cnf-nodes-limit", "table.optimizer.join.null-filter-threshold",
            "table.optimizer.rows-per-local-agg", "table.optimizer.semi-anti-join.build-distinct.ndv-ratio",
            "table.optimizer.shuffle-by-partial-key-enabled", "table.optimizer.smj.remove-sort-enabled");
    private static Set<String> tableKeys;
    private static boolean tableKeysLoaded;

    /**
     * Every {@code table.*} key that the Flink version on the class path defines, including the
     * deprecated names it still reads; null when the option classes cannot be inspected, in which
     * case every {@code table.*} key is accepted.
     */
    static synchronized Set<String> tableKeys() {
        if (!tableKeysLoaded) {
            tableKeysLoaded = true;
            try {
                Set<String> keys = new HashSet<>(PLANNER_KEYS);
                for (String name : new String[] {
                    "org.apache.flink.table.api.config.ExecutionConfigOptions",
                    "org.apache.flink.table.api.config.OptimizerConfigOptions",
                    "org.apache.flink.table.api.config.TableConfigOptions"
                }) {
                    for (Field field : Class.forName(name).getFields()) {
                        if (Modifier.isStatic(field.getModifiers()) && ConfigOption.class.isAssignableFrom(field.getType())) {
                            ConfigOption<?> option = (ConfigOption<?>) field.get(null);
                            keys.add(option.key());
                            for (FallbackKey fallback : option.fallbackKeys()) {
                                keys.add(fallback.getKey());
                            }
                        }
                    }
                }
                tableKeys = keys;
            } catch (ReflectiveOperationException | RuntimeException | LinkageError e) {
                tableKeys = null;
            }
        }
        return tableKeys;
    }

    enum Kind {
        SET,
        RESET,
        DEFINITION,
        INSERT
    }

    /** One thing to do. {@code key}/{@code value} for SET and RESET, {@code sql} for the others. */
    static final class Step {
        final Kind kind;
        final String key;
        final String value;
        final String sql;
        final int line;

        private Step(Kind kind, String key, String value, String sql, int line) {
            this.kind = kind;
            this.key = key;
            this.value = value;
            this.sql = sql;
            this.line = line;
        }
    }

    /** Every step in script order; this is what runs. */
    final List<Step> steps = new ArrayList<>();
    /** The configuration after the whole script, the definitions and the INSERTs: views of {@link #steps}. */
    final Map<String, String> config = new LinkedHashMap<>();
    final List<SqlScript.Statement> ddl = new ArrayList<>();
    final List<SqlScript.Statement> inserts = new ArrayList<>();

    static SqlJobPlan of(List<SqlScript.Statement> statements) {
        SqlJobPlan plan = new SqlJobPlan();
        for (SqlScript.Statement statement : statements) {
            plan.add(statement);
        }
        if (plan.inserts.isEmpty()) {
            throw new IllegalArgumentException("The SQL script has no INSERT statement, so there is no job to run.");
        }
        return plan;
    }

    private void add(SqlScript.Statement statement) {
        String sql = statement.sql;
        Matcher begin = STATEMENT_SET_BEGIN.matcher(sql);
        if (begin.find()) {
            sql = sql.substring(begin.end()).trim();
            if (sql.isEmpty()) {
                return;
            }
        }
        sql = EXECUTE_INSERT.matcher(sql).replaceFirst("");
        String keyword = firstWord(sql);
        switch (keyword) {
            case "END":
                if (sql.trim().equalsIgnoreCase("END")) {
                    return;
                }
                break;
            case "SET":
                set(sql, statement);
                return;
            case "RESET":
                reset(sql, statement);
                return;
            case "INSERT":
                inserts.add(new SqlScript.Statement(sql, statement.line));
                steps.add(new Step(Kind.INSERT, null, null, sql, statement.line));
                return;
            case "CREATE":
            case "REPLACE":
                if (TABLE_DEFINITION.matcher(sql).find() && hasTopLevelAs(sql)) {
                    throw new IllegalArgumentException(
                            "Unsupported statement on line " + statement.line + ": CREATE TABLE ... AS SELECT"
                                    + " starts a job of its own. Write a CREATE TABLE followed by an INSERT INTO.");
                }
                if (keyword.equals("REPLACE")) {
                    break;
                }
                if (MATERIALIZED_TABLE.matcher(sql).find()) {
                    break;
                }
                ddl.add(new SqlScript.Statement(sql, statement.line));
                steps.add(new Step(Kind.DEFINITION, null, null, sql, statement.line));
                return;
            case "ALTER":
                if (MATERIALIZED_TABLE.matcher(sql).find()) {
                    break;
                }
                // fall through
            case "DROP":
            case "USE":
            case "LOAD":
            case "UNLOAD":
                ddl.add(new SqlScript.Statement(sql, statement.line));
                steps.add(new Step(Kind.DEFINITION, null, null, sql, statement.line));
                return;
            default:
                break;
        }
        throw new IllegalArgumentException(
                "Unsupported statement on line " + statement.line
                        + (keyword.isEmpty() ? "" : " (" + keyword + ")")
                        + ": a deployed job can only define tables, views and functions (CREATE, DROP, ALTER, USE,"
                        + " LOAD, UNLOAD), set options and INSERT.");
    }

    /**
     * True when the keyword AS appears outside parentheses and quotes. In a CREATE TABLE that only
     * happens in CREATE TABLE ... AS SELECT; computed columns ({@code c AS expr}) are inside the
     * column list.
     */
    static boolean hasTopLevelAs(String sql) {
        int depth = 0;
        int n = sql.length();
        for (int i = 0; i < n; i++) {
            char c = sql.charAt(i);
            if (c == '\'' || c == '`' || c == '"') {
                i++;
                while (i < n) {
                    if (sql.charAt(i) == c) {
                        if (i + 1 < n && sql.charAt(i + 1) == c) {
                            i++; // doubled quote
                        } else {
                            break;
                        }
                    }
                    i++;
                }
            } else if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            } else if (depth == 0
                    && (c == 'A' || c == 'a')
                    && i + 1 < n
                    && (sql.charAt(i + 1) == 'S' || sql.charAt(i + 1) == 's')
                    && (i == 0 || !isWordChar(sql.charAt(i - 1)))
                    && (i + 2 >= n || !isWordChar(sql.charAt(i + 2)))) {
                return true;
            }
        }
        return false;
    }

    private static boolean isWordChar(char c) {
        return Character.isLetterOrDigit(c) || c == '_' || c == '$';
    }

    private void set(String sql, SqlScript.Statement statement) {
        String[] parsed = parseSet(sql);
        if (parsed == null) {
            throw new IllegalArgumentException(
                    "Cannot parse SET on line " + statement.line + "; use SET 'key' = 'value'");
        }
        String key = parsed[0];
        String value = parsed[1];
        requireSettable("SET", key, value, statement);
        requireBeforeInserts("SET", key, statement);
        config.put(key, value);
        steps.add(new Step(Kind.SET, key, value, null, statement.line));
    }

    private void reset(String sql, SqlScript.Statement statement) {
        String key = parseReset(sql);
        if (key == null) {
            throw new IllegalArgumentException(
                    "Cannot parse RESET on line " + statement.line + "; use RESET 'key'");
        }
        requireSettable("RESET", key, "streaming", statement);
        requireBeforeInserts("RESET", key, statement);
        config.remove(key);
        steps.add(new Step(Kind.RESET, key, null, null, statement.line));
    }

    /**
     * Key and value of {@code SET 'key' = 'value'} or {@code SET key = value} (the value quoted or
     * not), or null when the statement has another shape. Written without regular expressions: a
     * value can be long, and a pattern that repeats a group over it overflows the stack.
     */
    static String[] parseSet(String sql) {
        int n = sql.length();
        int i = skipSpace(sql, 3);
        if (i == 3 || i >= n) {
            return null;
        }
        if (sql.charAt(i) == '\'') {
            int keyEnd = quotedEnd(sql, i);
            if (keyEnd < 0) {
                return null;
            }
            int eq = skipSpace(sql, keyEnd);
            if (eq >= n || sql.charAt(eq) != '=') {
                return null;
            }
            int valueStart = skipSpace(sql, eq + 1);
            if (valueStart >= n || sql.charAt(valueStart) != '\'' || quotedEnd(sql, valueStart) != n) {
                return null;
            }
            return new String[] {unquote(sql.substring(i, keyEnd)), unquote(sql.substring(valueStart))};
        }
        int keyEnd = i;
        while (keyEnd < n && !isSpace(sql.charAt(keyEnd)) && sql.charAt(keyEnd) != '=' && sql.charAt(keyEnd) != '\'') {
            keyEnd++;
        }
        int eq = skipSpace(sql, keyEnd);
        if (keyEnd == i || eq >= n || sql.charAt(eq) != '=') {
            return null;
        }
        String rest = sql.substring(eq + 1).trim();
        boolean quoted = rest.startsWith("'") && quotedEnd(rest, 0) == rest.length();
        if ((!quoted && rest.indexOf('\'') >= 0) || unquote(rest).isEmpty()) {
            return null;
        }
        return new String[] {sql.substring(i, keyEnd), unquote(rest)};
    }

    /** The key of {@code RESET 'key'} or {@code RESET key}, or null. */
    static String parseReset(String sql) {
        int n = sql.length();
        int i = skipSpace(sql, 5);
        if (i == 5 || i >= n) {
            return null;
        }
        if (sql.charAt(i) == '\'') {
            return quotedEnd(sql, i) == n ? unquote(sql.substring(i)) : null;
        }
        for (int k = i; k < n; k++) {
            if (isSpace(sql.charAt(k)) || sql.charAt(k) == '\'') {
                return null;
            }
        }
        return sql.substring(i);
    }

    private static boolean isSpace(char c) {
        return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\u000B';
    }

    private static int skipSpace(String s, int from) {
        int i = from;
        while (i < s.length() && isSpace(s.charAt(i))) {
            i++;
        }
        return i;
    }

    /** The index after the quote that closes the string literal starting at {@code start}, or -1. */
    private static int quotedEnd(String s, int start) {
        int i = start + 1;
        while (i < s.length()) {
            if (s.charAt(i) == '\'') {
                if (i + 1 < s.length() && s.charAt(i + 1) == '\'') {
                    i += 2;
                    continue;
                }
                return i + 1;
            }
            i++;
        }
        return -1;
    }

    private void requireBeforeInserts(String verb, String key, SqlScript.Statement statement) {
        if (!inserts.isEmpty()) {
            throw new IllegalArgumentException(
                    verb + " '" + key + "' on line " + statement.line + " comes after an INSERT. All INSERTs of the"
                            + " script run as one job with one configuration, so it would also apply to the INSERTs"
                            + " above it. Move it before the first INSERT.");
        }
    }

    private static void requireSettable(String verb, String key, String value, SqlScript.Statement statement) {
        if (!key.equals(key.trim()) || key.isEmpty()) {
            throw new IllegalArgumentException(
                    verb + " on line " + statement.line + " has a key that is empty or starts or ends with a space.");
        }
        boolean managed = MANAGED_KEYS.contains(key);
        for (String prefix : MANAGED_PREFIXES) {
            managed |= key.startsWith(prefix);
        }
        if (managed) {
            throw new IllegalArgumentException(
                    verb + " '" + key + "' on line " + statement.line
                            + " is managed by Managed Service for Apache Flink. Configure checkpointing,"
                            + " restart behaviour, parallelism and resources in the application configuration"
                            + " instead.");
        }
        if (key.startsWith("table.")) {
            Set<String> known = tableKeys();
            if (known != null && !known.contains(key)) {
                throw new IllegalArgumentException(
                        verb + " '" + key + "' on line " + statement.line + " is not a table option of Flink 1.20:"
                                + " the key is misspelt, or it exists only in another Flink distribution (such as"
                                + " VVR). Flink would ignore it; correct or remove the statement.");
            }
        } else if (!ALLOWED_KEYS.contains(key)) {
            throw new IllegalArgumentException(
                    verb + " '" + key + "' on line " + statement.line + " is not supported. Accepted keys are the"
                            + " table.* options of Flink 1.20, pipeline.name, pipeline.object-reuse,"
                            + " pipeline.operator-chaining.enabled, pipeline.auto-watermark-interval,"
                            + " execution.buffer-timeout.interval, execution.buffer-timeout.enabled and"
                            + " execution.runtime-mode. Other keys are either set by the service or have no"
                            + " effect in open-source Flink; remove the statement.");
        }
        if (key.equals("execution.runtime-mode") && !value.equalsIgnoreCase("streaming")) {
            throw new IllegalArgumentException(
                    "SET 'execution.runtime-mode' = '" + value + "' on line " + statement.line
                            + " is not supported: the launcher runs streaming jobs.");
        }
    }

    private static String unquote(String v) {
        if (v.length() >= 2 && v.startsWith("'") && v.endsWith("'")) {
            return v.substring(1, v.length() - 1).replace("''", "'");
        }
        return v;
    }

    private static String firstWord(String sql) {
        int i = 0;
        while (i < sql.length() && (Character.isLetter(sql.charAt(i)))) {
            i++;
        }
        return sql.substring(0, i).toUpperCase(Locale.ROOT);
    }
}
