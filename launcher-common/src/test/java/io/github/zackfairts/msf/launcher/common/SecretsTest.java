package io.github.zackfairts.msf.launcher.common;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.function.UnaryOperator;

import org.junit.jupiter.api.Test;

class SecretsTest {

    @Test
    void findsAndResolvesPlaceholders() {
        String text = "u=${secret_values.user} p=${secret_values.db.pass-1} again=${secret_values.user}";
        assertEquals(Set.of("user", "db.pass-1"), SecretPlaceholders.names(text));
        String out = SecretPlaceholders.resolve(
                text, Map.of("user", "root", "db.pass-1", "a$1\\b"), UnaryOperator.identity());
        assertEquals("u=root p=a$1\\b again=root", out);
    }

    @Test
    void missingPlaceholderListsNamesButNoValues() {
        IllegalArgumentException e = assertThrows(
                IllegalArgumentException.class,
                () -> SecretPlaceholders.resolve(
                        "${secret_values.a} ${secret_values.b}", Map.of("a", "TOP-SECRET"), UnaryOperator.identity()));
        assertTrue(e.getMessage().contains("[b]"), e.getMessage());
        assertFalse(e.getMessage().contains("TOP-SECRET"));
    }

    @Test
    void mergesJsonSecretsAndRejectsConflicts() {
        Map<String, String> secrets = Map.of(
                "one", "{\"host\":\"db.internal\",\"port\":3306,\"ssl\":true}",
                "two", "{\"host\":\"db.internal\",\"password\":\"p'\\\"w\"}",
                "bad", "{\"host\":\"other\"}",
                "list", "[1,2]",
                "nested", "{\"x\":{\"y\":1}}");
        Map<String, String> merged = SecretValues.merge(List.of("one", "two"), secrets::get);
        assertEquals("db.internal", merged.get("host"));
        assertEquals("3306", merged.get("port"));
        assertEquals("true", merged.get("ssl"));
        assertEquals("p'\"w", merged.get("password"));

        assertThrows(IllegalArgumentException.class, () -> SecretValues.merge(List.of("one", "bad"), secrets::get));
        assertThrows(IllegalArgumentException.class, () -> SecretValues.merge(List.of("list"), secrets::get));
        assertThrows(IllegalArgumentException.class, () -> SecretValues.merge(List.of("nested"), secrets::get));
    }

    @Test
    void noPlaceholdersMeansNoSecretsManagerCall() {
        assertTrue(SecretValues.loadFor(Set.of(), Map.of()).isEmpty());
    }

    @Test
    void placeholdersWithoutSecretIdsFailEarly() {
        IllegalArgumentException e = assertThrows(
                IllegalArgumentException.class, () -> SecretValues.loadFor(Set.of("x"), Map.of()));
        assertTrue(e.getMessage().contains("SecretValues.secretIds"));
    }

    @Test
    void propertyGroupValidation() {
        Properties p = new Properties();
        p.setProperty("bucket", " my-bucket ");
        p.setProperty("key", "  ");
        p.setProperty("secretIds", "a, ,b,");
        PropertyGroup g = PropertyGroup.of("CdcPipeline", p);
        assertEquals("my-bucket", g.required("bucket"));
        assertThrows(IllegalArgumentException.class, () -> g.required("key"));
        assertEquals(List.of("a", "b"), g.list("secretIds"));
        assertThrows(IllegalArgumentException.class, () -> PropertyGroup.required(Map.of(), "CdcPipeline"));
        assertThrows(IllegalArgumentException.class, () -> S3TextObject.from(g));
    }

    @Test
    void onlyKeysUsedByTheJobAreChecked() {
        Map<String, String> secrets = Map.of(
                "mysql", "{\"username\":\"cdc\",\"password\":\"m-pw\",\"mysql_host\":\"db\",\"tags\":[\"a\"],\"n\":null}",
                "starrocks", "{\"username\":\"flink\",\"password\":\"s-pw\",\"sr_host\":\"fe\"}",
                "blank", "  ");
        // username and password differ between the two secrets, but the job uses neither name
        Map<String, String> merged =
                SecretValues.merge(Set.of("mysql_host", "sr_host"), List.of("mysql", "starrocks"), secrets::get);
        assertEquals(Map.of("mysql_host", "db", "sr_host", "fe"), merged);
        // a used key must still be unambiguous and scalar
        IllegalArgumentException conflict = assertThrows(
                IllegalArgumentException.class,
                () -> SecretValues.merge(Set.of("password"), List.of("mysql", "starrocks"), secrets::get));
        assertFalse(conflict.getMessage().contains("m-pw") || conflict.getMessage().contains("s-pw"));
        assertThrows(
                IllegalArgumentException.class, () -> SecretValues.merge(Set.of("tags"), List.of("mysql"), secrets::get));
        IllegalArgumentException blank = assertThrows(
                IllegalArgumentException.class, () -> SecretValues.merge(Set.of("x"), List.of("blank"), secrets::get));
        assertTrue(blank.getMessage().contains("not a JSON object"), blank.getMessage());
    }

    @Test
    void scrubberReplacesSecretValuesInTheWholeExceptionChain() {
        SecretScrubber scrubber = SecretScrubber.of(Map.of("sr_password", "Sup3r'S3cret", "sr_user", "flink_etl", "n", "7"));
        Exception clean = new IllegalStateException("nothing secret, line 7", new RuntimeException("inner"));
        assertSame(clean, scrubber.sanitize(clean));

        RuntimeException root = new RuntimeException("Encountered \"Sup3r'S3cret\" at line 2");
        IllegalArgumentException top = new IllegalArgumentException(
                "Statement failed: 'password' = 'Sup3r''S3cret', 'username' = 'flink_etl'", new IllegalStateException(root));
        top.addSuppressed(new RuntimeException("also Sup3r'S3cret"));
        Throwable safe = scrubber.sanitize(top);
        java.io.StringWriter printed = new java.io.StringWriter();
        safe.printStackTrace(new java.io.PrintWriter(printed));
        String text = printed.toString();
        assertFalse(text.contains("S3cret"), text);
        assertFalse(text.contains("flink_etl"), text);
        assertTrue(text.contains("java.lang.IllegalArgumentException: Statement failed: 'password' ="
                + " '${secret_values.sr_password}', 'username' = '${secret_values.sr_user}'"), text);
        assertTrue(text.contains("Caused by: java.lang.RuntimeException: Encountered \"${secret_values.sr_password}\""), text);
        assertTrue(text.contains("Suppressed: java.lang.RuntimeException: also ${secret_values.sr_password}"), text);
        assertTrue(text.contains("line 2"), "short values are left alone: " + text);
        assertEquals(top.getStackTrace().length, safe.getStackTrace().length);
        assertSame(null, scrubber.scrub(null));
    }

    private static String printed(Throwable t) {
        java.io.StringWriter out = new java.io.StringWriter();
        t.printStackTrace(new java.io.PrintWriter(out));
        return out.toString();
    }

    @Test
    void scrubberRecognisesTheFormsOtherComponentsPrint() {
        String pem = "-----BEGIN KEY-----\nMIIEvQIBADANBg\nkqhkiG9w0BAQEF\n-----END KEY-----";
        SecretScrubber scrubber = SecretScrubber.of(Map.of(
                "pem", pem, "pw", "Tr0ub\"4dor\\n3'xyz", "cn", "Passwörd密码1234", "url_pw", "a b&c=d/é", "port", "3306",
                "flag", "true", "x", "secret", "user", "mysql_user"));
        // the SQL parser's token image: backslash escapes, \\u for non-ASCII, around the doubled SQL quote
        assertEquals("Encountered \"\\'${secret_values.pw}\\'\"",
                scrubber.scrub("Encountered \"\\'Tr0ub\\\"4dor\\\\n3\\'\\'xyz\\'\""));
        assertEquals("Encountered \"\\'${secret_values.cn}\\'\"",
                scrubber.scrub("Encountered \"\\'Passw\\u00f6rd\\u5bc6\\u78011234\\'\""));
        assertEquals("'key'='${secret_values.pem}'", scrubber.scrub("'key'='" + pem + "'"));
        assertEquals("{\"k\":\"${secret_values.pem}\"}", scrubber.scrub("{\"k\":\"" + pem.replace("\n", "\\n") + "\"}"));
        assertEquals("?password=${secret_values.url_pw}&x", scrubber.scrub("?password=a+b%26c%3Dd%2F%C3%A9&x"));
        assertEquals("?password=${secret_values.url_pw}&x", scrubber.scrub("?password=a%20b%26c%3Dd%2F%C3%A9&x"));
        // ports, small numbers and booleans stay readable
        assertEquals("at line 3306, column 12 is true", scrubber.scrub("at line 3306, column 12 is true"));
        // one pass: a value that is part of a placeholder's own text does not corrupt earlier replacements
        assertEquals("${secret_values.user} and ${secret_values.x}", scrubber.scrub("mysql_user and secret"));
    }

    @Test
    void sanitizeNeverFailsAndNeverReturnsAValue() {
        SecretScrubber scrubber = SecretScrubber.of(Map.of("pw", "hunter2-hunter2"));
        // circular cause chain
        RuntimeException a = new RuntimeException("a hunter2-hunter2");
        RuntimeException b = new RuntimeException("b", a);
        a.initCause(b);
        assertFalse(printed(scrubber.sanitize(a)).contains("hunter2"));
        // very long chain
        Throwable deep = new RuntimeException("root hunter2-hunter2");
        for (int i = 0; i < 20000; i++) {
            deep = new RuntimeException("level " + i, deep);
        }
        assertFalse(printed(scrubber.sanitize(deep)).contains("hunter2"));
        // an exception that cannot be inspected
        RuntimeException broken = new RuntimeException("x") {
            @Override
            public String getMessage() {
                throw new IllegalStateException("hunter2-hunter2");
            }
        };
        Throwable safe = scrubber.sanitize(new RuntimeException("outer", broken));
        assertTrue(safe.getMessage().contains("message is withheld"), safe.getMessage());
        // a value only visible in a custom rendering
        RuntimeException custom = new RuntimeException("plain") {
            @Override
            public String toString() {
                return "Custom[hunter2-hunter2]";
            }
        };
        assertFalse(printed(scrubber.sanitize(custom)).contains("hunter2"));
        // Errors are handled like exceptions, and a clean one is returned as it is
        Error error = new AssertionError("digest hunter2-hunter2");
        assertFalse(printed(scrubber.sanitize(error)).contains("hunter2"));
        Error cleanError = new AssertionError("nothing here");
        assertSame(cleanError, scrubber.sanitize(cleanError));
    }

    @Test
    void malformedPlaceholdersAreRejected() {
        for (String bad : List.of(
                "${secret_values.}", "${secret_values.my key}", "${secret_values.名字}", "${ secret_values.v }",
                "${secret_values.v", "${secret_values}",
                // near misses that would otherwise reach the database as literal text
                "${SECRET_VALUES.pw}", "${Secret_Values.pw}", "${secret_value.pw}", "${{secret_values.pw}}",
                "$secret_values.pw", "{secret_values.pw}", "$ {secret_values.pw}", "{{ secret_values.pw }}")) {
            IllegalArgumentException e =
                    assertThrows(IllegalArgumentException.class, () -> SecretPlaceholders.names("host: " + bad), bad);
            assertTrue(e.getMessage().contains("Malformed secret placeholder"), e.getMessage());
        }
        // other variables, and valid placeholders next to braces and dollars, are left alone
        assertEquals(Set.of("a.b-c_1"), SecretPlaceholders.names("${secret_values.a.b-c_1} ${other.x} ${secret_values_x}"));
        assertEquals(
                Set.of("u", "p"),
                SecretPlaceholders.names("{\"user\":\"${secret_values.u}\"} {${secret_values.p}} $${secret_values.u} my_secret_values.x"));
    }

    @Test
    void malformedPlaceholderMessageDoesNotRepeatTheRestOfTheLine() {
        String text = "a: 1\nb: 2\njaas: 'x required username=\"${secret_values.u\" password=\"Hunter2pw\";'";
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SecretPlaceholders.names(text, 10));
        assertTrue(e.getMessage().contains("on line 12, starting with ${secret_values.u ."), e.getMessage());
        assertFalse(e.getMessage().contains("Hunter2pw") || e.getMessage().contains("password"), e.getMessage());
        IllegalArgumentException noLine = assertThrows(IllegalArgumentException.class, () -> SecretPlaceholders.names(text));
        assertFalse(noLine.getMessage().contains("line"), noLine.getMessage());
        assertEquals(3, SecretPlaceholders.lineBreaks("a\rb\r\nc\nd", 0, 8));
    }

    @Test
    void aValueThatIsPartOfAPlaceholderNameDoesNotHideTheMessage() {
        // values that also occur in the placeholder text the scrubber writes, or in the words printStackTrace adds
        SecretScrubber scrubber = SecretScrubber.of(Map.of(
                "sr_password", "password", "kafka_user", "kafka", "mysql_host", "mysql", "x", "used", "y", "omitted"));
        Throwable options = scrubber.sanitize(new IllegalStateException(
                "Unsupported options: no.such.option. Table options are: 'connector'='kafka' 'password'='******'",
                new RuntimeException("jdbc:mysql://db:3306 rejected")));
        String text = printed(options);
        assertFalse(text.contains("message is withheld"), text);
        assertTrue(text.contains("'connector'='${secret_values.kafka_user}' '${secret_values.sr_password}'='******'"), text);
        assertTrue(text.contains("Caused by: java.lang.RuntimeException: jdbc:${secret_values.mysql_host}://db:3306"), text);
        // scrubbing what was already scrubbed changes nothing
        String once = scrubber.scrub("'connector'='kafka' password mysql used");
        assertEquals("'connector'='${secret_values.kafka_user}' ${secret_values.sr_password} ${secret_values.mysql_host}"
                + " ${secret_values.x}", once);
        assertEquals(once, scrubber.scrub(once));
        // "Caused by:" is not an occurrence of the value "used": nothing to hide, the exception comes back as it is
        Exception chain = new IllegalStateException("outer", new RuntimeException("inner"));
        assertSame(chain, scrubber.sanitize(chain));
        Throwable inUse = scrubber.sanitize(new IllegalStateException("port already used", new RuntimeException("inner")));
        assertTrue(printed(inUse).contains("port already ${secret_values.x}"), printed(inUse));
        assertTrue(printed(inUse).contains("Caused by: java.lang.RuntimeException: inner"), printed(inUse));
        // the note that ends a very long chain contains "omitted"
        Throwable deep = new RuntimeException("root used");
        for (int i = 0; i < 200; i++) {
            deep = new RuntimeException("level " + i + " used", deep);
        }
        assertFalse(printed(scrubber.sanitize(deep)).contains("message is withheld"));
    }

    @Test
    void overlappingValuesLeaveNoFragment() {
        SecretScrubber scrubber = SecretScrubber.of(Map.of("user", "admin", "pw", "minister2024", "a", "abcdef", "b", "bcde"));
        String out = scrubber.scrub("token administer2024 rejected, abcdef too");
        assertEquals("token ${secret_values.user}${secret_values.pw} rejected, ${secret_values.a} too", out);
        Throwable safe = scrubber.sanitize(new RuntimeException("token administer2024 rejected"));
        assertFalse(printed(safe).contains("ister2024") || printed(safe).contains("admin"), printed(safe));
        assertFalse(printed(safe).contains("message is withheld"), printed(safe));
    }

    @Test
    void linesOfAMultiLineValueAreRecognisedOnTheirOwn() {
        String pem = "-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASC\n  BKcwggSjAgEAAoIBAQC7\r\nab\n-----END PRIVATE KEY-----";
        SecretScrubber scrubber = SecretScrubber.of(Map.of("key", pem, "pw", "a b&c=d/é"));
        // a lexer quotes a quoted name or string only up to the first line break
        Throwable safe = scrubber.sanitize(new RuntimeException(
                "Lexical error at line 3, column 14. Encountered: \"\\n\" (10), after : \"`MIIEvQIBADANBgkqhkiG9w0BAQEFAASC\"",
                new RuntimeException("near BKcwggSjAgEAAoIBAQC7 and -----BEGIN PRIVATE KEY-----")));
        String text = printed(safe);
        assertFalse(text.contains("MIIEvQ") || text.contains("BKcwgg") || text.contains("BEGIN PRIVATE"), text);
        assertTrue(text.contains("after : \"`${secret_values.key}\""), text);
        assertEquals("the whole ${secret_values.key} value", scrubber.scrub("the whole " + pem + " value"));
        // percent-encoding with lower-case hex digits
        assertEquals("?password=${secret_values.pw}&x", scrubber.scrub("?password=a%20b%26c%3dd%2f%c3%a9&x"));
        assertEquals("?password=${secret_values.pw}&x", scrubber.scrub("?password=a+b%26c%3dd%2f%c3%a9&x"));
    }
}
