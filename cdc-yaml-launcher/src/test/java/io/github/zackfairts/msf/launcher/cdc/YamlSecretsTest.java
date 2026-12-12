package io.github.zackfairts.msf.launcher.cdc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.flink.cdc.cli.parser.YamlPipelineDefinitionParser;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.composer.definition.PipelineDef;
import org.apache.flink.cdc.composer.definition.RouteDef;
import org.junit.jupiter.api.Test;

class YamlSecretsTest {
    private static final String NASTY = "p@ss: #not-a-comment 'single' \"double\" \\ ${x} \n second line";

    private static String fixture() throws Exception {
        return new String(
                YamlSecretsTest.class.getResourceAsStream("/multi-table.yaml").readAllBytes(), StandardCharsets.UTF_8);
    }

    private static Map<String, String> values() {
        Map<String, String> v = new HashMap<>();
        v.put("mysql_host", "mysql.example.internal");
        v.put("mysql_port", "3306");
        v.put("mysql_user", "cdc_reader");
        v.put("mysql_password", NASTY);
        v.put("sr_host", "sr.example.internal");
        v.put("sr_user", "flink");
        v.put("sr_password", "plain");
        return v;
    }

    @Test
    void commentPlaceholdersAreIgnored() throws Exception {
        assertEquals(
                Set.of("mysql_host", "mysql_port", "mysql_user", "mysql_password", "sr_host", "sr_user", "sr_password"),
                YamlSecrets.names(fixture()));
    }

    @Test
    void definitionWithoutPlaceholdersIsUntouched() throws Exception {
        String yaml = "# comment\nsource:\n  type: mysql   # trailing\n";
        assertSame(yaml, YamlSecrets.resolve(yaml, Map.of()));
    }

    @Test
    void resolvedYamlParsesInFlinkCdcWithExactValues() throws Exception {
        String resolved = YamlSecrets.resolve(fixture(), values());
        PipelineDef def = new YamlPipelineDefinitionParser().parse(resolved, new Configuration());

        Map<String, String> source = def.getSource().getConfig().toMap();
        assertEquals("mysql.example.internal", source.get("hostname"));
        assertEquals("3306", source.get("port"));
        assertEquals(NASTY, source.get("password"));
        assertEquals("when_needed", source.get("debezium.snapshot.mode"));
        assertEquals("true", source.get("scan.parse.online.schema.changes.enabled"));

        Map<String, String> sink = def.getSink().getConfig().toMap();
        assertEquals("jdbc:mysql://sr.example.internal:9030", sink.get("jdbc-url"));
        assertEquals("sr.example.internal:8030", sink.get("load-url"));
        assertEquals("flink", sink.get("sink.properties.warehouse"));
        assertEquals("3", sink.get("table.create.properties.replication_num"));

        List<RouteDef> routes = def.getRoute();
        assertEquals(2, routes.size());
        assertEquals("ods.customers", routes.get(1).getSinkTable());
        assertEquals(
                "id, TO_DATE(timestampadd(hour, 8, create_time)) as `day`, amount",
                def.getTransforms().get(0).getProjection());
        assertEquals("multi-table", def.getConfig().toMap().get("name"));
    }

    @Test
    void missingSecretFails() throws Exception {
        Map<String, String> v = values();
        v.remove("sr_password");
        assertThrows(IllegalArgumentException.class, () -> YamlSecrets.resolve(fixture(), v));
    }

    @Test
    void placeholderInAKeyIsRejected() {
        IllegalArgumentException e = assertThrows(
                IllegalArgumentException.class,
                () -> YamlSecrets.names("source:\n  type: mysql\n  \"${secret_values.k}\": x\n"));
        org.junit.jupiter.api.Assertions.assertTrue(e.getMessage().contains("only supported in values"), e.getMessage());
    }

    @Test
    void syntaxErrorIsReportedWithoutTheSourceLine() {
        String broken = "source:\n  type: mysql\n  password: hard:coded: Pa55w0rd\n   bad-indent: [1, 2\nsink:\n  type: starrocks\n";
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> YamlSecrets.names(broken));
        org.junit.jupiter.api.Assertions.assertTrue(e.getMessage().contains("not valid YAML at line 3, column "), e.getMessage());
        org.junit.jupiter.api.Assertions.assertFalse(e.getMessage().contains("Pa55w0rd"), e.getMessage());
        org.junit.jupiter.api.Assertions.assertFalse(e.getMessage().contains("bad-indent"), e.getMessage());
        org.junit.jupiter.api.Assertions.assertNull(e.getCause());
    }

    @Test
    void syntaxErrorNeverRepeatsCharactersOfTheValue() {
        String head = "source:\n  type: mysql\n  hostname: db\n";
        for (String line : List.of(
                "  password: \"Z\\Uq7Hunter2Xy9\"",
                "  password: \"Z\\uq7Hunter2Xy9\"",
                "  password: \"Z\\qHunter2Xy9\"",
                "  password: !!float Zq7Hunter2Xy9",
                "  password: 'Zq7Hunter2Xy9",
                "\tpassword: Zq7Hunter2Xy9",
                "  password Zq7Hunter2Xy9\n  port: 1",
                "  password: @Zq7Hunter2Xy9",
                "  password: [Zq7Hunter2Xy9")) {
            Exception e = assertThrows(Exception.class, () -> YamlSecrets.names(head + line + "\n"), line);
            String message = String.valueOf(e.getMessage());
            for (String part : List.of("Hunter", "q7", "Xy9", "Zq")) {
                org.junit.jupiter.api.Assertions.assertFalse(message.contains(part), line + " -> " + message);
            }
            org.junit.jupiter.api.Assertions.assertTrue(
                    !(e instanceof IllegalArgumentException) || message.contains(" line "), line + " -> " + message);
        }
        IllegalArgumentException tab = assertThrows(
                IllegalArgumentException.class, () -> YamlSecrets.names(head + "\tpassword: x\n"));
        org.junit.jupiter.api.Assertions.assertTrue(tab.getMessage().contains("at line 4, column 1: a tab"), tab.getMessage());
    }

    @Test
    void syntaxErrorGivesWhereTheBrokenValueStarts() {
        String base = "source:\n  type: mysql\n  hostname: h\n  port: 3306\n  username: u\n  password: PW\n"
                + "  tables: app_db.\\.*\n  server-id: 5400\n\nsink:\n  type: starrocks\n";
        // an unclosed quote is found at the end of the file; the line to fix is where it starts
        String quote = message(base.replace("password: PW", "password: 'Zq7Hunter2"));
        org.junit.jupiter.api.Assertions.assertTrue(
                quote.contains("at line 12, column 1: a quote is not closed.") && quote.contains("starts at line 6, column 13;")
                        && quote.contains("closing quote is missing"),
                quote);
        // an unclosed double quote runs into the backslash of the next line
        String escape = message(base.replace("password: PW", "password: \"Zq7Hunter2"));
        org.junit.jupiter.api.Assertions.assertTrue(
                escape.contains("at line 7, column ") && escape.contains("starts at line 6, column 13;"), escape);
        String key = message(base.replace("  port: 3306", "  port 3306"));
        org.junit.jupiter.api.Assertions.assertTrue(
                key.contains("at line 5, column 3: a line without ': '") && key.contains("starts at line 4, column 3."), key);
        String bracket = message(base.replace("tables: app_db.\\.*", "tables: [a, b"));
        org.junit.jupiter.api.Assertions.assertTrue(
                bracket.contains("a '[' is not closed") && bracket.contains("starts at line 7, column 11."), bracket);
        // the hint comes from what the parser says, not from the source line it quotes
        String tabInSource = message(base.replace("tables: app_db.\\.*", "tables: \"app_db.\\tbl_.* (TAB) \\q\""));
        org.junit.jupiter.api.Assertions.assertTrue(
                tabInSource.contains("an invalid backslash escape") && !tabInSource.contains("tab character"), tabInSource);
        String control = message(base.replace("password: PW", "password: a\u0001b"));
        org.junit.jupiter.api.Assertions.assertTrue(
                control.contains("near line 6: a control character"), control);
        for (String number : List.of(".nan", ".inf", "-.inf")) {
            String nan = message(base.replace("port: 3306", "port: " + number));
            org.junit.jupiter.api.Assertions.assertTrue(
                    nan.contains("near line 4, column ") && nan.contains("a number that cannot be read"), nan);
        }
        for (String m : List.of(quote, escape, key, bracket, tabInSource, control)) {
            org.junit.jupiter.api.Assertions.assertFalse(m.contains("Hunter") || m.contains("app_db") || m.contains("3306"), m);
        }
    }

    private static String message(String yaml) {
        return assertThrows(IllegalArgumentException.class, () -> YamlSecrets.names(yaml)).getMessage();
    }

    @Test
    void aKeyWrittenTwiceIsRejected() {
        // Flink CDC's parser would keep the second value silently
        String yaml = "source:\n  type: mysql\n  password: Hunter2pw\n  tables: app_db.a\n  tables: app_db.b\nsink:\n  type: starrocks\n";
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> YamlSecrets.names(yaml));
        assertTrue(e.getMessage().contains("a key appears twice"), e.getMessage());
        assertTrue(e.getMessage().contains("line 5"), e.getMessage());
        assertFalse(e.getMessage().contains("app_db"), e.getMessage());
        assertFalse(e.getMessage().contains("Hunter2pw"), e.getMessage());
    }

    @Test
    void aDuplicatedKeyNamedLikeAnotherProblemGetsTheDuplicateHint() {
        String yaml = "sink:\n  type: starrocks\n  sink.properties.escape: a\n  sink.properties.escape: b\n";
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> YamlSecrets.names(yaml));
        assertTrue(e.getMessage().contains("a key appears twice"), e.getMessage());
        assertFalse(e.getMessage().contains("backslash"), e.getMessage());
    }

    @Test
    void theSameKeyInDifferentMappingsIsFine() throws Exception {
        String yaml = "source:\n  type: mysql\n  name: a\nsink:\n  type: starrocks\n  name: a\nroute:\n  - source-table: x\n    sink-table: y\n  - source-table: x2\n    sink-table: y2\n";
        assertTrue(YamlSecrets.names(yaml).isEmpty());
    }
}
