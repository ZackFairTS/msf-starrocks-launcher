package io.github.zackfairts.msf.launcher.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.junit.jupiter.api.Test;

class SqlScriptTest {

    private static String fixture() throws Exception {
        return new String(
                SqlScriptTest.class.getResourceAsStream("/kafka-to-starrocks.sql").readAllBytes(),
                StandardCharsets.UTF_8);
    }

    private static List<SqlScript.Statement> parse(String sql, Map<String, String> secrets) {
        return SqlScript.statements(SqlScript.lex(sql), secrets);
    }

    @Test
    void splitsRealisticScriptRespectingCommentsAndLiterals() throws Exception {
        List<SqlScript.Segment> segments = SqlScript.lex(fixture());
        assertEquals(Set.of("kafka_servers", "sr_password"), SqlScript.secretNames(segments));

        List<SqlScript.Statement> statements = SqlScript.statements(
                segments, Map.of("kafka_servers", "b-1.msk:9098,b-2.msk:9098", "sr_password", "it's;--secret"));
        assertEquals(3, statements.size());
        assertEquals(1, statements.get(0).line);
        assertTrue(statements.get(0).sql.contains("'b-1.msk:9098,b-2.msk:9098'"));
        assertFalse(statements.get(0).sql.contains("latest-offset"), "line comment must be removed");
        assertTrue(statements.get(1).sql.contains("'password' = 'it''s;--secret'"));
        assertFalse(statements.get(1).sql.contains("block comment"));
        String insert = statements.get(2).sql;
        assertTrue(insert.startsWith("INSERT INTO sink_table"));
        assertTrue(insert.contains("REPLACE(eventExtra, '--', ';')"));
        assertTrue(insert.contains("eventName <> 'a;b'"));
        assertTrue(statements.get(1).sql.contains("'\\\\x02'"), "escaped separators are kept verbatim");
    }

    @Test
    void escapesSecretsPerContext() {
        Map<String, String> s = Map.of("v", "a'b`c\"d", "id", "orders_v2");
        String sql = "CREATE TABLE `t_${secret_values.v}` WITH ('k'='${secret_values.v}', \"x\"=\"${secret_values.v}\");"
                + "INSERT INTO ${secret_values.id} SELECT 1";
        List<SqlScript.Statement> st = parse(sql, s);
        assertEquals(
                "CREATE TABLE `t_a'b``c\"d` WITH ('k'='a''b`c\"d', \"x\"=\"a'b`c\"\"d\")", st.get(0).sql);
        assertEquals("INSERT INTO orders_v2 SELECT 1", st.get(1).sql);
        assertThrows(
                IllegalArgumentException.class, () -> parse("INSERT INTO ${secret_values.v} SELECT 1", s));
    }

    @Test
    void unterminatedQuoteIsReportedWithLine() {
        IllegalArgumentException e =
                assertThrows(IllegalArgumentException.class, () -> SqlScript.lex("SELECT 1;\nSELECT 'oops"));
        assertTrue(e.getMessage().contains("line 2"), e.getMessage());
    }

    @Test
    void planCollectsSetDdlAndInserts() {
        SqlJobPlan plan = SqlJobPlan.of(parse(
                "SET 'table.exec.sink.not-null-enforcer' = 'DROP';\n"
                        + "SET pipeline.name = 'it''s';\n"
                        + "SET 'table.exec.state.ttl' = '1 d'; RESET 'table.exec.state.ttl';\n"
                        + "CREATE TEMPORARY TABLE s (x INT) WITH ('connector'='datagen');\n"
                        + "BEGIN STATEMENT SET;\n"
                        + "INSERT INTO a SELECT x FROM s;\n"
                        + "EXECUTE INSERT INTO b SELECT x FROM s;\n"
                        + "END;",
                Map.of()));
        assertEquals(Map.of("table.exec.sink.not-null-enforcer", "DROP", "pipeline.name", "it's"), plan.config);
        assertEquals(1, plan.ddl.size());
        assertEquals(2, plan.inserts.size());
        assertTrue(plan.inserts.get(1).sql.startsWith("INSERT INTO b"));

        SqlJobPlan wrapped = SqlJobPlan.of(parse(
                "EXECUTE STATEMENT SET BEGIN INSERT INTO a SELECT 1; INSERT INTO b SELECT 2; END;", Map.of()));
        assertEquals(2, wrapped.inserts.size());
    }

    @Test
    void planRejectsWhatCannotRunOnMsf() {
        assertThrows(IllegalArgumentException.class, () -> SqlJobPlan.of(parse("CREATE TABLE t (x INT);", Map.of())));
        assertThrows(IllegalArgumentException.class, () -> SqlJobPlan.of(parse("SELECT 1; INSERT INTO a SELECT 1;", Map.of())));
        IllegalArgumentException e = assertThrows(
                IllegalArgumentException.class,
                () -> SqlJobPlan.of(parse("SET 'execution.checkpointing.interval' = '10s'; INSERT INTO a SELECT 1;", Map.of())));
        assertTrue(e.getMessage().contains("line 1"));
    }

    @Test
    void runsOneJobWithAllInsertsOnARealTableEnvironment() throws Exception {
        String sql = "CREATE TEMPORARY TABLE src (id INT, name STRING) WITH ('connector'='datagen','number-of-rows'='20');\n"
                + "CREATE TEMPORARY TABLE a (id INT) WITH ('connector'='blackhole');\n"
                + "CREATE TEMPORARY TABLE b (name STRING) WITH ('connector'='blackhole');\n"
                + "INSERT INTO a SELECT id FROM src;\n"
                + "INSERT INTO b SELECT name FROM src;";
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(
                StreamExecutionEnvironment.getExecutionEnvironment(), EnvironmentSettings.inStreamingMode());
        SqlJobPlan plan = SqlJobPlan.of(parse(sql, Map.of()));
        FlinkSqlApplication.run(tEnv, plan, "unit-test-job").await();
        assertEquals("unit-test-job", tEnv.getConfig().get(org.apache.flink.configuration.PipelineOptions.NAME));
    }

    private static StreamTableEnvironment tableEnvironment() {
        return StreamTableEnvironment.create(
                StreamExecutionEnvironment.getExecutionEnvironment(), EnvironmentSettings.inStreamingMode());
    }

    @Test
    void hintsAreKeptAndCommentsAreNot() {
        List<SqlScript.Statement> st = parse(
                "INSERT INTO snk /* note; ${secret_values.ignored} */ SELECT id FROM src"
                        + " /*+ OPTIONS('scan.startup.mode'='latest-offset', 'k'='${secret_values.v}') */ -- tail\n;",
                Map.of("v", "it's"));
        assertEquals(1, st.size());
        assertEquals(
                "INSERT INTO snk   SELECT id FROM src /*+ OPTIONS('scan.startup.mode'='latest-offset', 'k'='it''s') */",
                st.get(0).sql);
    }

    @Test
    void hintTakesEffectOnARealTableEnvironment() {
        StreamTableEnvironment tEnv = tableEnvironment();
        SqlJobPlan plan = SqlJobPlan.of(parse(
                "CREATE TEMPORARY TABLE src (id INT) WITH ('connector'='datagen','number-of-rows'='5');\n"
                        + "CREATE TEMPORARY TABLE snk (id INT) WITH ('connector'='blackhole');\n"
                        + "INSERT INTO snk SELECT id FROM src /*+ OPTIONS('number-of-rows'='2') */;",
                Map.of()));
        String explained = FlinkSqlApplication.prepare(tEnv, plan, null).explain();
        assertTrue(explained.contains("number-of-rows") && explained.contains("2"), explained);
    }

    @Test
    void statementsRunInScriptOrder() {
        StreamTableEnvironment tEnv = tableEnvironment();
        SqlJobPlan plan = SqlJobPlan.of(parse(
                "CREATE TEMPORARY TABLE src (id INT) WITH ('connector'='datagen','number-of-rows'='5');\n"
                        + "CREATE TEMPORARY TABLE sink_a (id INT) WITH ('connector'='blackhole');\n"
                        + "CREATE TEMPORARY TABLE sink_b (id INT) WITH ('connector'='blackhole');\n"
                        + "CREATE TEMPORARY VIEW v AS SELECT id FROM src WHERE id <= 2;\n"
                        + "INSERT INTO sink_a SELECT id FROM v;\n"
                        + "DROP TEMPORARY VIEW v;\n"
                        + "CREATE TEMPORARY VIEW v AS SELECT id FROM src WHERE id > 2;\n"
                        + "INSERT INTO sink_b SELECT id FROM v;",
                Map.of()));
        assertEquals(
                List.of("DEFINITION", "DEFINITION", "DEFINITION", "DEFINITION", "INSERT", "DEFINITION", "DEFINITION", "INSERT"),
                plan.steps.stream().map(s -> s.kind.name()).collect(java.util.stream.Collectors.toList()));
        String explained = FlinkSqlApplication.prepare(tEnv, plan, null).explain();
        String optimized = explained.substring(explained.indexOf("== Optimized Physical Plan =="));
        int a = optimized.indexOf("sink_a");
        int b = optimized.indexOf("sink_b");
        assertTrue(a >= 0 && b > a, optimized);
        // each sink reads through the view as it was defined above its INSERT
        assertTrue(optimized.substring(a, b).contains("<=(id, 2)"), optimized);
        assertTrue(optimized.substring(b).contains(">(id, 2)"), optimized);
    }

    @Test
    void setAndResetBeforeTheFirstInsertAreApplied() {
        StreamTableEnvironment tEnv = tableEnvironment();
        SqlJobPlan plan = SqlJobPlan.of(parse(
                "SET 'table.local-time-zone' = 'Asia/Shanghai';\n"
                        + "SET 'table.exec.sink.not-null-enforcer' = 'DROP'; RESET 'table.exec.sink.not-null-enforcer';\n"
                        + "SET 'execution.runtime-mode' = 'streaming';\n"
                        + "CREATE TEMPORARY TABLE src (id INT) WITH ('connector'='datagen');\n"
                        + "CREATE TEMPORARY TABLE snk (id INT) WITH ('connector'='blackhole');\n"
                        + "INSERT INTO snk SELECT id FROM src;",
                Map.of()));
        FlinkSqlApplication.prepare(tEnv, plan, "named");
        assertEquals("Asia/Shanghai", tEnv.getConfig().getConfiguration().getString("table.local-time-zone", null));
        assertFalse(tEnv.getConfig().getConfiguration().containsKey("table.exec.sink.not-null-enforcer"));
        assertEquals("named", tEnv.getConfig().get(org.apache.flink.configuration.PipelineOptions.NAME));
    }

    @Test
    void planRejectsStatementsThatStartAnotherJobOrOverrideMsf() {
        String insert = " INSERT INTO a SELECT 1;";
        for (String bad : List.of(
                "CREATE TABLE t WITH ('connector'='blackhole') AS SELECT 1;",
                "create temporary table if not exists t\nas\nselect 1;",
                "REPLACE TABLE t AS SELECT 1;",
                "CREATE OR REPLACE TABLE t AS SELECT 1;",
                "CREATE MATERIALIZED TABLE m FRESHNESS = INTERVAL '1' MINUTE AS SELECT 1;",
                "(SELECT 1);",
                "EXECUTE PLAN '/tmp/plan.json';",
                "COMPILE PLAN '/tmp/plan.json' FOR INSERT INTO a SELECT 1;",
                "CALL sys.compact('t');",
                "TRUNCATE TABLE t;",
                "ANALYZE TABLE t COMPUTE STATISTICS;",
                "SET 'parallelism.default' = '3';",
                "SET 'pipeline.max-parallelism' = '128';",
                "SET 'execution.runtime-mode' = 'batch';",
                "RESET 'execution.checkpointing.interval';",
                "SET 'execution.state-recovery.path' = 's3://x/y';",
                "SET 'execution.state-recovery.ignore-unclaimed-state' = 'true';",
                "SET 'execution.savepoint-restore-mode' = 'CLAIM';",
                "SET 'table.exec.resource.default-parallelism' = '32';",
                "SET 'pipeline.jars' = 'file:///x.jar';",
                "SET 'execution.target' = 'local';",
                "SET 'table.dml-sync' = 'true';",
                "SET '$internal.pipeline.job-id' = 'abc';",
                "SET 'some.vvr.only.option' = '1';",
                "SET \"table.local-time-zone\" = \"UTC\";",
                "SET table.local-time-zone =;",
                "SET table.local-time-zone = 'UTC' 'd';",
                "SET 'table.local-time-zone' = UTC;",
                "SET 'table.local-time-zone' = 'UTC' x;",
                "SET 'table.local-time-zone';",
                "SET;",
                "RESET 'table.local-time-zone' x;",
                "RESET table.local-time-zone x;",
                "RESET;")) {
            IllegalArgumentException e = assertThrows(
                    IllegalArgumentException.class, () -> SqlJobPlan.of(parse(bad + insert, Map.of())), bad);
            assertTrue(e.getMessage().contains("line 1"), e.getMessage());
        }
        // not CTAS: AS inside the column list, a quoted name, a string, a view
        SqlJobPlan ok = SqlJobPlan.of(parse(
                "CREATE TEMPORARY TABLE t (a INT, b AS a + 1, `as` STRING, ts AS PROCTIME()) COMMENT ' as select '"
                        + " WITH ('connector'='datagen', 'x' = 'as');\n"
                        + "CREATE TEMPORARY VIEW v AS SELECT a FROM t;\n"
                        + "CREATE TEMPORARY FUNCTION f AS 'com.example.F';\n"
                        + "ALTER TABLE t SET ('k'='v'); USE CATALOG default_catalog; LOAD MODULE hive;\n"
                        + "INSERT INTO a SELECT a FROM v;",
                Map.of()));
        assertEquals(6, ok.ddl.size());
        assertEquals(7, ok.steps.size());
    }

    @Test
    void bareSecretMustBeOneToken() {
        // anything else could join the text around it into a comment, or be quoted in part by the parser
        for (String value : List.of("1--2", "-5", "5-", "a/", "db.tbl", "host:9030", "Abc123xyz-Def456.Ghi789", "1.5", "9a")) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> parse("INSERT INTO t SELECT id -${secret_values.v} FROM s", Map.of("v", value)),
                    value);
        }
        assertEquals("INSERT INTO t SELECT id -42 FROM tbl_1",
                parse("INSERT INTO t SELECT id -${secret_values.n} FROM ${secret_values.t}", Map.of("n", "42", "t", "tbl_1")).get(0).sql);
    }

    @Test
    void setAfterAnInsertIsRejected() {
        for (String late : List.of("SET 'table.local-time-zone' = 'UTC';", "RESET 'table.local-time-zone';")) {
            IllegalArgumentException e = assertThrows(
                    IllegalArgumentException.class,
                    () -> SqlJobPlan.of(parse("INSERT INTO a SELECT 1;\n" + late + "\nINSERT INTO b SELECT 2;", Map.of())));
            assertTrue(e.getMessage().contains("line 2") && e.getMessage().contains("after an INSERT"), e.getMessage());
        }
    }

    @Test
    void wrapperMessageIsScrubbedBeforeItIsShortened() {
        String pem = "-----BEGIN KEY-----\nMIIEvQIBADANBg\nkqhkiG9w0BAQEF\n-----END KEY-----";
        Map<String, String> secrets = Map.of(
                "pem", pem, "spaced", "correct  horse\tbattery", "long_user", "u".repeat(20) + "-0123456789abcdefghijklmnopqrstuvwxyz");
        io.github.zackfairts.msf.launcher.common.SecretScrubber scrubber =
                io.github.zackfairts.msf.launcher.common.SecretScrubber.of(secrets);
        for (int padding = 0; padding < 140; padding++) {
            // Flink dumps every option of a table that fails validation; the padding moves the values across the cut
            String sql = "CREATE TEMPORARY TABLE src (id INT) WITH ('connector'='datagen', 'no.such.option'='"
                    + "p".repeat(padding) + "', 'properties.ssl.keystore.key'='${secret_values.pem}',"
                    + " 'x.spaced'='${secret_values.spaced}', 'username'='${secret_values.long_user}');\n"
                    + "CREATE TEMPORARY TABLE snk (id INT) WITH ('connector'='blackhole');\n"
                    + "INSERT INTO snk SELECT id FROM src;";
            SqlJobPlan plan = SqlJobPlan.of(parse(sql, secrets));
            RuntimeException raw = assertThrows(
                    RuntimeException.class,
                    () -> FlinkSqlApplication.prepare(tableEnvironment(), plan, null, scrubber).explain());
            java.io.StringWriter out = new java.io.StringWriter();
            scrubber.sanitize(raw).printStackTrace(new java.io.PrintWriter(out));
            String text = out.toString();
            for (String fragment : List.of("MIIEvQ", "kqhkiG", "horse", "battery", "0123456", "uvwxyz", "uuuuuu")) {
                assertFalse(text.contains(fragment), "padding " + padding + ": " + fragment + " in\n" + text);
            }
            if (padding == 0) {
                assertTrue(text.contains("${secret_values.pem}"), text);
            }
        }
    }

    @Test
    void plannerMessageWithASecretIsScrubbedBeforeItLeavesMain() {
        Map<String, String> secrets = Map.of("pw", "Sup3rS3cretPw", "url", "jdbc:mysql://fe:9030?user=u&password=hunter22");
        // the author forgot the quotes around the first placeholder; the parser quotes the token it stopped at
        String sql = "CREATE TEMPORARY TABLE snk (id INT) WITH ('connector'='blackhole', 'password' = ${secret_values.pw});\n"
                + "INSERT INTO snk SELECT 1;";
        SqlJobPlan plan = SqlJobPlan.of(parse(sql, secrets));
        RuntimeException raw = assertThrows(
                RuntimeException.class, () -> FlinkSqlApplication.prepare(tableEnvironment(), plan, null));
        java.io.StringWriter before = new java.io.StringWriter();
        raw.printStackTrace(new java.io.PrintWriter(before));
        assertTrue(before.toString().contains("Sup3rS3cretPw"), "the test must exercise a real leak");

        Throwable safe = io.github.zackfairts.msf.launcher.common.SecretScrubber.of(secrets).sanitize(raw);
        java.io.StringWriter after = new java.io.StringWriter();
        safe.printStackTrace(new java.io.PrintWriter(after));
        assertFalse(after.toString().contains("Sup3rS3cretPw"), after.toString());
        assertTrue(after.toString().contains("${secret_values.pw}"), after.toString());
        assertTrue(after.toString().contains("Statement starting on line 1 failed"), after.toString());

        // an unsupported option makes Flink print every option of the table, including the JDBC URL
        String dump = "CREATE TEMPORARY TABLE src (id INT) WITH ('connector'='datagen');\n"
                + "CREATE TEMPORARY TABLE snk (id INT) WITH ('connector'='blackhole', 'jdbc-url'='${secret_values.url}');\n"
                + "INSERT INTO snk SELECT id FROM src;";
        SqlJobPlan dumpPlan = SqlJobPlan.of(parse(dump, secrets));
        RuntimeException rawDump = assertThrows(
                RuntimeException.class, () -> FlinkSqlApplication.prepare(tableEnvironment(), dumpPlan, null).explain());
        java.io.StringWriter dumpAfter = new java.io.StringWriter();
        io.github.zackfairts.msf.launcher.common.SecretScrubber.of(secrets)
                .sanitize(rawDump)
                .printStackTrace(new java.io.PrintWriter(dumpAfter));
        assertFalse(dumpAfter.toString().contains("hunter22"), dumpAfter.toString());
    }

    @Test
    void aValueThatIsAlsoPartOfAClassNameDoesNotHideTheMessage() {
        io.github.zackfairts.msf.launcher.common.SecretScrubber scrubber =
                io.github.zackfairts.msf.launcher.common.SecretScrubber.of(Map.of("sr_user", "flink"));
        // org.apache.flink... in class names and stack frames is not a leak
        RuntimeException clean = new org.apache.flink.table.api.ValidationException("Unable to create a sink");
        org.junit.jupiter.api.Assertions.assertSame(clean, scrubber.sanitize(clean));

        Throwable safe = scrubber.sanitize(new org.apache.flink.table.api.ValidationException(
                "Table options are: 'username'='flink'", new IllegalStateException("inner")));
        java.io.StringWriter out = new java.io.StringWriter();
        safe.printStackTrace(new java.io.PrintWriter(out));
        assertTrue(out.toString().contains(
                "org.apache.flink.table.api.ValidationException: Table options are: 'username'='${secret_values.sr_user}'"),
                out.toString());
        assertTrue(out.toString().contains("Caused by: java.lang.IllegalStateException: inner"), out.toString());
    }

    @Test
    void carriageReturnEndsALineComment() {
        // a file with CR-only line endings: Flink's parser ends a "--" comment at the CR, so must the launcher
        String script = "CREATE TEMPORARY TABLE s (x INT) WITH ('connector'='datagen');\r"
                + "INSERT INTO a SELECT x FROM s;\r-- second sink\rINSERT INTO b SELECT x FROM s;\r"
                + "-- last\rINSERT INTO c\rSELECT x FROM ${secret_values.bad};\r";
        SqlJobPlan plan = SqlJobPlan.of(parse(script.replace("${secret_values.bad}", "s"), Map.of()));
        assertEquals(3, plan.inserts.size());
        assertEquals(List.of(2, 4, 6), List.of(plan.inserts.get(0).line, plan.inserts.get(1).line, plan.inserts.get(2).line));
        assertFalse(plan.inserts.get(1).sql.contains("second sink"));
        // CR LF counts once, and a comment still ends at the line break
        SqlJobPlan crlf = SqlJobPlan.of(parse(script.replace("${secret_values.bad}", "s").replace("\r", "\r\n"), Map.of()));
        assertEquals(List.of(2, 4, 6), List.of(crlf.inserts.get(0).line, crlf.inserts.get(1).line, crlf.inserts.get(2).line));
        // line numbers in errors follow the same rule
        IllegalArgumentException e = assertThrows(
                IllegalArgumentException.class, () -> parse(script, Map.of("bad", "a b")));
        assertTrue(e.getMessage().contains("on line 7"), e.getMessage());
    }

    @Test
    void carriageReturnOnlyScriptRunsOnARealTableEnvironment() throws Exception {
        StreamTableEnvironment tEnv = tableEnvironment();
        // the assumption about Flink: its parser ends a "--" comment at a lone CR (two columns, not one)
        assertEquals(2, tEnv.sqlQuery("SELECT 1 AS a -- note\r, 2 AS b").getResolvedSchema().getColumnCount());
        String sql = "CREATE TEMPORARY TABLE src (id INT, name STRING) WITH ('connector'='datagen','number-of-rows'='20');\r"
                + "CREATE TEMPORARY TABLE a (id INT) WITH ('connector'='blackhole');\r"
                + "CREATE TEMPORARY TABLE b (name STRING) WITH ('connector'='blackhole');\r"
                + "INSERT INTO a SELECT id -- the key\rFROM src;\r-- second sink\rINSERT INTO b SELECT name FROM src;\r";
        SqlJobPlan plan = SqlJobPlan.of(parse(sql, Map.of()));
        assertEquals(2, plan.inserts.size());
        FlinkSqlApplication.run(tEnv, plan, null).await();
    }

    @Test
    void errorsNameTheLineOfThePlaceholder() {
        String script = "CREATE TEMPORARY TABLE s (x INT) WITH ('connector'='datagen');\n\n\nINSERT INTO t\nSELECT x\n"
                + "FROM ${secret_values.tbl};";
        IllegalArgumentException bare =
                assertThrows(IllegalArgumentException.class, () -> parse(script, Map.of("tbl", "db.tbl; DROP")));
        assertTrue(bare.getMessage().contains("on line 6"), bare.getMessage());
        assertFalse(bare.getMessage().contains("DROP"), bare.getMessage());

        String malformed = "CREATE TEMPORARY TABLE s (x INT) WITH (\n 'connector'='jdbc',\n"
                + " 'url'='jdbc:mysql://h/db?user=${secret_values.u&password=Hunter2pw');\nINSERT INTO t SELECT x FROM s;";
        IllegalArgumentException e =
                assertThrows(IllegalArgumentException.class, () -> SqlScript.secretNames(SqlScript.lex(malformed)));
        assertTrue(e.getMessage().contains("Malformed secret placeholder on line 3"), e.getMessage());
        assertTrue(e.getMessage().contains("${secret_values.u "), e.getMessage());
        assertFalse(e.getMessage().contains("Hunter2pw"), e.getMessage());
        // a comment may say anything
        assertEquals(Set.of(), SqlScript.secretNames(SqlScript.lex("-- use ${SECRET_VALUES.x} or {secret_values.y}\nSELECT 1;")));
    }

    @Test
    void tableOptionsAreCheckedAgainstFlink() {
        String insert = "\nINSERT INTO a SELECT 1;";
        assertTrue(SqlJobPlan.tableKeys().size() > 80, "option classes of Flink were inspected");
        for (String ok : List.of(
                "SET 'table.exec.state.ttl' = '1 d';",
                "SET 'table.local-time-zone' = 'Asia/Shanghai';",
                "SET 'table.exec.mini-batch.enabled' = 'true';",
                "SET 'table.exec.mini-batch.allow-latency' = '5 s';",
                "SET 'table.exec.sink.upsert-materialize' = 'NONE';",
                "SET 'table.exec.sink.not-null-enforcer' = 'DROP';",
                "SET 'table.optimizer.join-reorder-enabled' = 'true';",
                "SET 'table.exec.source.idle-timeout' = '30 s';",
                "SET 'table.exec.emit.early-fire.enabled' = 'true';", // defined in the planner
                "SET 'table.exec.emit.early-fire.delay' = '10 s';",
                "SET 'table.exec.topn-cache-size' = '100';", // deprecated name that Flink still reads
                "RESET 'table.exec.state.ttl';",
                "SET 'pipeline.operator-chaining.enabled' = 'false';",
                "SET 'pipeline.operator-chaining' = 'false';",
                "SET 'execution.buffer-timeout.interval' = '50 ms';",
                "SET 'execution.buffer-timeout.enabled' = 'false';",
                "SET 'execution.buffer-timeout' = '50 ms';",
                "SET table.exec.state.ttl = 1d;")) {
            assertEquals(1, SqlJobPlan.of(parse(ok + insert, Map.of())).inserts.size(), ok);
        }
        for (String bad : List.of(
                "SET 'table.exec.state.tll' = '1 d';", // typo
                "SET 'table.optimizer.source-merge.enabled' = 'true';", // not an option of Flink 1.20
                "SET 'table.anything.at.all' = 'x';",
                "SET 'table.' = 'x';",
                "RESET 'table.exec.state.tll';")) {
            IllegalArgumentException e = assertThrows(
                    IllegalArgumentException.class, () -> SqlJobPlan.of(parse(bad + insert, Map.of())), bad);
            assertTrue(e.getMessage().contains("line 1") && e.getMessage().contains("not a table option of Flink 1.20"),
                    e.getMessage());
            assertTrue(e.getMessage().startsWith(bad.startsWith("RESET") ? "RESET '" : "SET '"), e.getMessage());
        }
        for (String spaced : List.of(
                "SET 'table.exec.resource.default-parallelism ' = '4';",
                "SET ' table.local-time-zone' = 'UTC';",
                "SET 'pipeline.name ' = 'x';",
                "SET '' = 'x';")) {
            IllegalArgumentException e = assertThrows(
                    IllegalArgumentException.class, () -> SqlJobPlan.of(parse(spaced + insert, Map.of())), spaced);
            assertTrue(e.getMessage().contains("starts or ends with a space"), e.getMessage());
        }
        IllegalArgumentException reset = assertThrows(
                IllegalArgumentException.class,
                () -> SqlJobPlan.of(parse("RESET 'execution.checkpointing.interval';" + insert, Map.of())));
        assertTrue(reset.getMessage().startsWith("RESET 'execution.checkpointing.interval' on line 1 is managed"),
                reset.getMessage());
    }

    @Test
    void aVeryLongSetValueDoesNotOverflowTheStack() {
        String plain = "x".repeat(100_000);
        String quotes = "it''s ".repeat(20_000);
        SqlJobPlan plan = SqlJobPlan.of(parse(
                "SET 'pipeline.name' = '" + plain + "';\nSET 'table.local-time-zone' = '" + quotes + "';\n"
                        + "SET pipeline.object-reuse = '" + quotes + "';\nINSERT INTO a SELECT 1;",
                Map.of()));
        assertEquals(plain, plan.config.get("pipeline.name"));
        assertEquals("it's ".repeat(20_000), plan.config.get("table.local-time-zone"));
        assertEquals("it's ".repeat(20_000), plan.config.get("pipeline.object-reuse"));
    }

    @Test
    void reasonHasNoNullForAnExceptionWithoutMessage() {
        String reason = FlinkSqlApplication.reason(
                new IllegalStateException(), io.github.zackfairts.msf.launcher.common.SecretScrubber.of(Map.of()));
        assertTrue(reason.startsWith("IllegalStateException "), reason);
    }
}
