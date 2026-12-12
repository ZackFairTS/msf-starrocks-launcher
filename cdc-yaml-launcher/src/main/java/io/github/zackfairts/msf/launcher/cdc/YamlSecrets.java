package io.github.zackfairts.msf.launcher.cdc;

import java.io.IOException;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import io.github.zackfairts.msf.launcher.common.SecretPlaceholders;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonLocation;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonParser;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.TextNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.dataformat.yaml.YAMLGenerator;
import org.apache.flink.shaded.jackson2.org.yaml.snakeyaml.reader.ReaderException;

/**
 * Resolves secret placeholders inside a Flink CDC pipeline YAML.
 *
 * <p>Substitution happens on the parsed tree, not on the text, so a password containing
 * {@code :}, {@code #}, quotes or a newline cannot change the YAML structure. The YAML is parsed
 * with the same Jackson YAML parser that Flink CDC itself uses. Placeholders in comments are
 * ignored. A definition without placeholders is passed through byte for byte. Placeholders are
 * supported in values only; one inside a mapping key is rejected.
 *
 * <p>A YAML syntax error is reported with its position and a hint written by the launcher.
 * The parser's own message is not passed on, since it quotes the source line and can repeat parts
 * of a value, which may be a credential written directly into the file.
 */
final class YamlSecrets {
    // Flink CDC's own parser keeps the last of two equal keys without a word, so a second `tables:` or
    // a repeated option further down would silently replace the first. Here that is an error.
    private static final ObjectMapper YAML =
            new ObjectMapper(new YAMLFactory()
                    .disable(YAMLGenerator.Feature.WRITE_DOC_START_MARKER)
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION));

    private YamlSecrets() {}

    static Set<String> names(String yaml) throws IOException {
        Set<String> names = new TreeSet<>();
        collect(parse(yaml), names);
        return names;
    }

    private static JsonNode parse(String yaml) throws IOException {
        try {
            return YAML.readTree(yaml);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException(describe(e, yaml));
        }
    }

    /** A position line of the parser, " in 'reader', line L, column C:"; quoted source lines are indented further. */
    private static final Pattern MARK = Pattern.compile("(?m)^ in '[^'\\n]*', line (\\d+), column (\\d+):?\\s*$");
    /** Parser wording to a hint in the launcher's own words, first match wins. */
    private static final String[][] HINTS = {
        // first, so that a duplicated key whose name contains one of the words below gets the right hint
        {"Duplicate field", "a key appears twice in the same mapping; keep one of them"},
        {"\\t(TAB)", "a tab character is used for indentation; use spaces"},
        {"mapping values are not allowed", "a ':' appears where a value was expected; check the indentation of this line and"
                + " put values that contain ': ' in quotes"},
        {"escape", "an invalid backslash escape in a double-quoted string; use single quotes or double the backslash"},
        {"quoted scalar", "a quote is not closed"},
        {"could not find expected ':'", "a line without ': ' (a key without a value), or text continuing a value above"
                + " with the wrong indentation"},
        {"flow sequence", "a '[' is not closed"},
        {"flow mapping", "a '{' is not closed"},
        {"expected <block end>", "the indentation of this line does not match the lines above"},
        {"block mapping", "the indentation of this line does not match the lines above"},
        {"block collection", "the indentation of this line does not match the lines above"},
        {"uplicate", "a key appears twice in the same mapping; keep one of them"},
        {"special characters are not allowed", "a control character that YAML does not allow"},
        {"Malformed numeric value", "a number that cannot be read (.nan and .inf are not supported); put the value in"
                + " quotes"},
        {"alias", "an '*' or '&' at the start of a value; put the value in quotes"},
        {"cannot start any token", "a value starts with a character that must be quoted (such as '@' or '`')"},
    };

    /**
     * Position of the problem and a hint in the launcher's own words. Nothing of the parser's
     * message is passed on: besides the quoted source line it can repeat characters of the value
     * it failed on. The hint is chosen from the parser's own sentences only, never from the source
     * lines it quotes. The parser reports up to two positions, where the value or block it was
     * reading starts and where it gave up; both are given when they differ, because for an
     * unclosed quote or bracket the first one is the line to fix.
     */
    static String describe(JsonProcessingException e, String yaml) {
        String original = String.valueOf(e.getOriginalMessage());
        StringBuilder sentences = new StringBuilder();
        for (String line : original.split("\\R")) {
            if (!line.isEmpty() && !Character.isWhitespace(line.charAt(0))) {
                sentences.append(line).append('\n');
            }
        }
        String hint = "a syntax error";
        for (String[] candidate : HINTS) {
            if (sentences.indexOf(candidate[0]) >= 0) {
                hint = candidate[1];
                break;
            }
        }
        String[] first = null;
        String[] last = null;
        Matcher mark = MARK.matcher(original);
        while (mark.find()) {
            last = new String[] {mark.group(1), mark.group(2)};
            first = first == null ? last : first;
        }
        String position = "";
        String start = "";
        if (last != null) {
            position = " at line " + last[0] + ", column " + last[1];
            if (!first[0].equals(last[0]) || !first[1].equals(last[1])) {
                start = " The value or block that was being read starts at line " + first[0] + ", column " + first[1]
                        + (sentences.indexOf("quoted scalar") >= 0 && !first[0].equals(last[0])
                                ? "; if it should end on that line, its closing quote is missing."
                                : ".");
            }
        } else if (e.getCause() instanceof ReaderException && yaml != null) {
            // an unreadable character: the parser gives the offset in the text, not a line
            int points = ((ReaderException) e.getCause()).getPosition();
            points = Math.max(0, Math.min(points, yaml.codePointCount(0, yaml.length())));
            position = " near line " + (1 + SecretPlaceholders.lineBreaks(yaml, 0, yaml.offsetByCodePoints(0, points)));
        } else {
            JsonLocation at = e.getLocation();
            if (at != null) {
                position = " near line " + at.getLineNr() + ", column " + at.getColumnNr();
            }
        }
        return "The pipeline definition is not valid YAML" + position + ": " + hint + "." + start;
    }

    static String resolve(String yaml, Map<String, String> values) throws IOException {
        JsonNode root = parse(yaml);
        Set<String> names = new TreeSet<>();
        collect(root, names);
        if (names.isEmpty()) {
            return yaml;
        }
        SecretPlaceholders.requireAll(names, values);
        return YAML.writeValueAsString(replace(root, values));
    }

    private static void collect(JsonNode node, Set<String> names) {
        if (node == null) {
            return;
        }
        if (node.isTextual()) {
            names.addAll(SecretPlaceholders.names(node.textValue()));
        }
        if (node.isObject()) {
            Iterator<String> keys = node.fieldNames();
            while (keys.hasNext()) {
                String key = keys.next();
                if (!SecretPlaceholders.names(key).isEmpty()) {
                    throw new IllegalArgumentException(
                            "Secret placeholders are only supported in values, not in the key '" + key + "'.");
                }
            }
        }
        for (JsonNode child : node) {
            collect(child, names);
        }
    }

    private static JsonNode replace(JsonNode node, Map<String, String> values) {
        if (node.isTextual()) {
            String text = node.textValue();
            return SecretPlaceholders.names(text).isEmpty()
                    ? node
                    : TextNode.valueOf(SecretPlaceholders.resolve(text, values, UnaryOperator.identity()));
        }
        if (node.isObject()) {
            ObjectNode object = (ObjectNode) node;
            Iterator<Map.Entry<String, JsonNode>> fields = object.fields();
            while (fields.hasNext()) {
                Map.Entry<String, JsonNode> field = fields.next();
                field.setValue(replace(field.getValue(), values));
            }
            return object;
        }
        if (node.isArray()) {
            ArrayNode array = (ArrayNode) node;
            for (int i = 0; i < array.size(); i++) {
                array.set(i, replace(array.get(i), values));
            }
            return array;
        }
        return node;
    }
}
