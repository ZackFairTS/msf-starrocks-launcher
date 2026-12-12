package io.github.zackfairts.msf.launcher.sql;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import io.github.zackfairts.msf.launcher.common.SecretPlaceholders;

/**
 * Splits a Flink SQL script into statements and resolves secret placeholders.
 *
 * <p>A small lexer tracks string literals ({@code '...'}), quoted identifiers ({@code `...`},
 * {@code "..."}) and comments ({@code --}, {@code /* *&#47;}), so a {@code ;} or {@code --} inside
 * a literal never splits a statement. Comments are removed; placeholders inside comments are
 * ignored. A {@code --} comment ends at a line feed or at a carriage return, as it does for
 * Flink's parser, and a carriage return on its own counts as a line break in line numbers. A hint ({@code /*+ ... *&#47;}) is not a comment: it is kept and lexed like other code,
 * so its string literals are escaped the same way. A secret value is escaped for the context it
 * appears in:
 *
 * <ul>
 *   <li>inside {@code '...'}: {@code '} becomes {@code ''}
 *   <li>inside {@code `...`}: {@code `} becomes {@code ``}
 *   <li>inside {@code "..."}: {@code "} becomes {@code ""}
 *   <li>bare SQL: only a plain identifier or an integer is accepted, anything else is rejected.
 *       Such a value is one token for the SQL parser, so it cannot join the text around it into a
 *       comment, and a parser message can only quote it whole, which the scrubber recognises.
 * </ul>
 */
final class SqlScript {
    /** One identifier or one integer: a single token for the SQL parser, whatever surrounds it. */
    private static final Pattern BARE_SAFE = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*|[0-9]+");

    enum Kind {
        CODE,
        SINGLE_QUOTED,
        DOUBLE_QUOTED,
        BACKTICK,
        COMMENT
    }

    static final class Segment {
        final Kind kind;
        final String text; // including the delimiters
        final int line;

        Segment(Kind kind, String text, int line) {
            this.kind = kind;
            this.text = text;
            this.line = line;
        }
    }

    /** A statement with the 1-based line it starts on. */
    static final class Statement {
        final String sql;
        final int line;

        Statement(String sql, int line) {
            this.sql = sql;
            this.line = line;
        }

        @Override
        public String toString() {
            return "line " + line + ": " + sql;
        }
    }

    private SqlScript() {}

    static List<Segment> lex(String script) {
        List<Segment> segments = new ArrayList<>();
        int i = 0;
        int line = 1;
        int n = script.length();
        StringBuilder code = new StringBuilder();
        int codeLine = 1;
        while (i < n) {
            char c = script.charAt(i);
            char next = i + 1 < n ? script.charAt(i + 1) : '\0';
            Kind kind = null;
            int end = -1;
            if (c == '-' && next == '-') {
                kind = Kind.COMMENT;
                end = i;
                while (end < n && script.charAt(end) != '\n' && script.charAt(end) != '\r') {
                    end++; // the line break stays code
                }
            } else if (c == '/' && next == '*' && i + 2 < n && script.charAt(i + 2) == '+') {
                // An optimizer hint. Removing it would change the job (OPTIONS, STATE_TTL, join hints).
                if (code.length() == 0) {
                    codeLine = line;
                }
                code.append("/*+");
                i += 3;
                continue;
            } else if (c == '/' && next == '*') {
                kind = Kind.COMMENT;
                int close = script.indexOf("*/", i + 2);
                if (close < 0) {
                    throw new IllegalArgumentException("Unterminated /* comment starting on line " + line);
                }
                end = close + 2;
            } else if (c == '\'' || c == '`' || c == '"') {
                kind = c == '\'' ? Kind.SINGLE_QUOTED : c == '`' ? Kind.BACKTICK : Kind.DOUBLE_QUOTED;
                end = closingQuote(script, i, c, line);
            }
            if (kind == null) {
                if (code.length() == 0) {
                    codeLine = line;
                }
                code.append(c);
                if (c == '\n' || (c == '\r' && next != '\n')) {
                    line++;
                }
                i++;
                continue;
            }
            if (code.length() > 0) {
                segments.add(new Segment(Kind.CODE, code.toString(), codeLine));
                code.setLength(0);
            }
            String text = script.substring(i, end);
            segments.add(new Segment(kind, text, line));
            line += SecretPlaceholders.lineBreaks(text, 0, text.length());
            i = end;
        }
        if (code.length() > 0) {
            segments.add(new Segment(Kind.CODE, code.toString(), codeLine));
        }
        return segments;
    }

    private static int closingQuote(String s, int start, char quote, int line) {
        int i = start + 1;
        while (i < s.length()) {
            if (s.charAt(i) == quote) {
                if (i + 1 < s.length() && s.charAt(i + 1) == quote) {
                    i += 2; // doubled quote is an escaped quote
                    continue;
                }
                return i + 1;
            }
            i++;
        }
        throw new IllegalArgumentException("Unterminated " + quote + " quote starting on line " + line);
    }

    /** Placeholder names outside comments. */
    static Set<String> secretNames(List<Segment> segments) {
        Set<String> names = new TreeSet<>();
        for (Segment s : segments) {
            if (s.kind != Kind.COMMENT) {
                names.addAll(SecretPlaceholders.names(s.text, s.line));
            }
        }
        return names;
    }

    /** Resolves placeholders, drops comments and splits on top-level semicolons. */
    static List<Statement> statements(List<Segment> segments, Map<String, String> secrets) {
        List<Statement> out = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        int startLine = -1;
        for (Segment s : segments) {
            if (s.kind == Kind.COMMENT) {
                current.append(' ');
                continue;
            }
            String text = resolve(s, secrets);
            if (s.kind != Kind.CODE) {
                if (startLine < 0) {
                    startLine = s.line;
                }
                current.append(text);
                continue;
            }
            int line = s.line;
            for (int i = 0; i < text.length(); i++) {
                char c = text.charAt(i);
                if (c == ';') {
                    flush(current, startLine, out);
                    startLine = -1;
                } else {
                    if (startLine < 0 && !Character.isWhitespace(c)) {
                        startLine = line;
                    }
                    current.append(c);
                }
                if (c == '\n' || (c == '\r' && (i + 1 >= text.length() || text.charAt(i + 1) != '\n'))) {
                    line++;
                }
            }
        }
        flush(current, startLine, out);
        return out;
    }

    private static void flush(StringBuilder current, int line, List<Statement> out) {
        String sql = current.toString().trim();
        if (!sql.isEmpty()) {
            out.add(new Statement(sql, line));
        }
        current.setLength(0);
    }

    private static String resolve(Segment s, Map<String, String> secrets) {
        if (SecretPlaceholders.names(s.text, s.line).isEmpty()) {
            return s.text;
        }
        switch (s.kind) {
            case SINGLE_QUOTED:
                return SecretPlaceholders.resolve(s.text, secrets, v -> v.replace("'", "''"));
            case BACKTICK:
                return SecretPlaceholders.resolve(s.text, secrets, v -> v.replace("`", "``"));
            case DOUBLE_QUOTED:
                return SecretPlaceholders.resolve(s.text, secrets, v -> v.replace("\"", "\"\""));
            default:
                return resolveBare(s, secrets);
        }
    }

    private static String resolveBare(Segment s, Map<String, String> secrets) {
        SecretPlaceholders.requireAll(SecretPlaceholders.names(s.text, s.line), secrets);
        Matcher m = SecretPlaceholders.PATTERN.matcher(s.text);
        StringBuilder out = new StringBuilder();
        int from = 0;
        while (m.find()) {
            String value = secrets.get(m.group(1));
            if (!BARE_SAFE.matcher(value).matches()) {
                throw new IllegalArgumentException(
                        "A secret placeholder on line " + (s.line + SecretPlaceholders.lineBreaks(s.text, 0, m.start()))
                                + " is not inside quotes and its value is not a plain identifier or integer."
                                + " Put the placeholder inside '...' (or `...` for a name).");
            }
            out.append(s.text, from, m.start()).append(value);
            from = m.end();
        }
        return out.append(s.text, from, s.text.length()).toString();
    }
}
