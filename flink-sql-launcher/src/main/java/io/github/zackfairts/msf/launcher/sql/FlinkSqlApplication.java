package io.github.zackfairts.msf.launcher.sql;

import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import io.github.zackfairts.msf.launcher.common.PropertyGroup;
import io.github.zackfairts.msf.launcher.common.S3TextObject;
import io.github.zackfairts.msf.launcher.common.SecretScrubber;
import io.github.zackfairts.msf.launcher.common.SecretValues;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.StatementSet;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * MSF entry point that runs one Flink SQL script stored in S3 as a single streaming job.
 *
 * <p>Runtime properties:
 *
 * <ul>
 *   <li>{@code SqlJob.bucket}, {@code SqlJob.key}: where the script is. Optional {@code versionId},
 *       {@code region} and {@code pipelineName} (the Flink job name).
 *   <li>{@code SecretValues.secretIds}: Secrets Manager secrets for {@code ${secret_values.*}}
 *       placeholders. Only needed when the script uses placeholders.
 * </ul>
 *
 * <p>Statement handling is described in {@link SqlJobPlan}. Statement text is never logged,
 * because it contains resolved secrets, and exceptions that leave {@code main} pass through
 * {@link SecretScrubber}, because Flink quotes parts of a failing statement in its messages.
 * Use placeholders in {@code WITH} options only: a value placed in a query (a literal in a
 * {@code WHERE} clause, an option in a hint) becomes part of the operator names that Flink shows
 * in its UI and logs.
 *
 * <p>The script is read every time MSF runs {@code main}: on start, and again after every
 * application update, scaling action or maintenance restart. Pin {@code versionId} in production;
 * the start-up log line records the version, ETag and SHA-256 that were actually used.
 */
public final class FlinkSqlApplication {
    static final String GROUP = "SqlJob";
    static final String PIPELINE_NAME = "pipelineName";
    private static final Logger LOG = LoggerFactory.getLogger(FlinkSqlApplication.class);

    private FlinkSqlApplication() {}

    public static void main(String[] args) throws Exception {
        Map<String, Properties> groups = PropertyGroup.loadAll();
        PropertyGroup job = PropertyGroup.required(groups, GROUP);
        S3TextObject source = S3TextObject.from(job);
        String script = source.read();

        List<SqlScript.Segment> segments = SqlScript.lex(script);
        Set<String> names = SqlScript.secretNames(segments);
        Map<String, String> secrets = SecretValues.loadFor(names, groups);
        if (!source.versionPinned()) {
            LOG.warn(
                    "{}.versionId is not set: the latest object is read on every restart of the application,"
                            + " so a changed file takes effect without an application update.",
                    GROUP);
        }
        SecretScrubber scrubber = SecretScrubber.of(secrets);
        try {
            SqlJobPlan plan = SqlJobPlan.of(SqlScript.statements(segments, secrets));
            LOG.info(
                    "Loaded Flink SQL script from {}: {} option(s), {} definition statement(s), {} INSERT(s),"
                            + " {} secret placeholder(s) resolved",
                    source.readDescription(),
                    plan.config.size(),
                    plan.ddl.size(),
                    plan.inserts.size(),
                    names.size());

            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
            StreamTableEnvironment tableEnv =
                    StreamTableEnvironment.create(env, EnvironmentSettings.inStreamingMode());
            // Do not wait for the job result. MSF submits the application the way the Flink web UI does,
            // and there TableResult.await() fails with "The Job Result cannot be fetched through the Job
            // Client when in Web Submission" although the job is running.
            prepare(tableEnv, plan, job.optional(PIPELINE_NAME).orElse(null), scrubber).execute();
        } catch (Throwable t) {
            Throwable safe = scrubber.sanitize(t);
            if (safe instanceof Error) {
                throw (Error) safe;
            }
            if (safe instanceof Exception) {
                throw (Exception) safe;
            }
            throw new RuntimeException(safe); // a Throwable that is neither; its text is already clean
        }
    }

    static TableResult run(StreamTableEnvironment tableEnv, SqlJobPlan plan, String pipelineName) {
        return prepare(tableEnv, plan, pipelineName, SecretScrubber.of(Map.of())).execute();
    }

    static StatementSet prepare(StreamTableEnvironment tableEnv, SqlJobPlan plan, String pipelineName) {
        return prepare(tableEnv, plan, pipelineName, SecretScrubber.of(Map.of()));
    }

    /**
     * Performs the steps in script order: definitions take effect where they stand and each INSERT
     * is planned against what is defined above it. Options are job-wide (the plan only accepts
     * them before the first INSERT). All INSERTs are then submitted as one job by the caller.
     */
    static StatementSet prepare(
            StreamTableEnvironment tableEnv, SqlJobPlan plan, String pipelineName, SecretScrubber scrubber) {
        StatementSet set = tableEnv.createStatementSet();
        for (SqlJobPlan.Step step : plan.steps) {
            try {
                switch (step.kind) {
                    case SET:
                        tableEnv.getConfig().getConfiguration().setString(step.key, step.value);
                        break;
                    case RESET:
                        tableEnv.getConfig().getConfiguration().removeKey(step.key);
                        break;
                    case DEFINITION:
                        tableEnv.executeSql(step.sql);
                        break;
                    default:
                        set.addInsertSql(step.sql);
                        break;
                }
            } catch (RuntimeException e) {
                throw new IllegalArgumentException(
                        (step.kind == SqlJobPlan.Kind.INSERT ? "INSERT" : "Statement") + " starting on line "
                                + step.line + " failed: " + reason(e, scrubber),
                        e);
            }
        }
        if (pipelineName != null) {
            tableEnv.getConfig().set(PipelineOptions.NAME, pipelineName);
        }
        return set;
    }

    /**
     * The planner's own message, so that the cause is visible where only the top-level message is
     * shown. Positions inside it count from the start of the statement, not of the script. The
     * message can quote parts of the statement, so secret values are replaced first, while the
     * text is still exactly as the planner wrote it; shortening it comes after that.
     */
    static String reason(Throwable e, SecretScrubber scrubber) {
        Throwable root = e;
        for (int depth = 0; depth < 64 && root.getCause() != null && root.getCause() != root; depth++) {
            root = root.getCause();
        }
        String message = e.getMessage() == null ? e.getClass().getSimpleName() : scrubber.scrub(e.getMessage());
        String rootMessage = root == e ? null : scrubber.scrub(root.getMessage());
        if (rootMessage != null && !message.contains(rootMessage)) {
            message = message + " (" + rootMessage + ")";
        }
        message = message.replaceAll("\\s+", " ").trim();
        return (message.length() > 600 ? message.substring(0, 600) + "..." : message)
                + " [line and column numbers in this message count from the start of the statement]";
    }
}
