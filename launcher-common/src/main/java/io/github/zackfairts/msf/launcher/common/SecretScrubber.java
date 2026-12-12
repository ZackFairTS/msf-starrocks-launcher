package io.github.zackfairts.msf.launcher.common;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Keeps resolved secret values out of exception messages.
 *
 * <p>MSF writes the exception that leaves {@code main} to CloudWatch, with its whole cause chain.
 * Flink and the connectors quote parts of the job definition in their messages (the token the SQL
 * parser stopped at, the options of a table that failed validation, a JDBC URL), and after
 * placeholder substitution those parts can be secret values. {@link #sanitize} replaces every
 * occurrence of a resolved value with the placeholder it came from, for example
 * {@code ${secret_values.mysql_password}}, so the message still says which setting was involved.
 *
 * <p>A value is recognised as it was written into the definition and in the forms in which other
 * components quote it: with SQL quotes doubled, with the SQL parser's backslash and {@code \\u}
 * escapes, JSON-escaped and URL-encoded. Each line of a multi-line value (a PEM key) that has at
 * least {@value #MIN_LINE_LENGTH} characters is recognised on its own as well, because a lexer
 * quotes such a value only up to its first line break. Occurrences are looked for at every
 * position, and occurrences that overlap are replaced together, so that no part of a value is left
 * over when one value ends with the beginning of another. Text that already is a placeholder
 * ({@code ${secret_values.NAME}}) is never changed, which makes the replacement safe to repeat.
 *
 * <p>Not replaced, because they cannot be kept secret and would only make messages unreadable:
 * values shorter than {@value #MIN_LENGTH} characters, numbers of up to {@value #MAX_PLAIN_DIGITS}
 * digits (ports, line numbers) and {@code true} / {@code false}.
 *
 * <p>An exception whose printed form contains no secret value is returned unchanged. Otherwise a
 * copy of the chain is returned with the same stack traces and the original class names in front
 * of the messages; the original exception objects are not attached, because they still hold the
 * values. The printed form of the copy is checked again, and if a value is still in it, a bare
 * exception without any of the original text is returned instead.
 */
public final class SecretScrubber {
    static final int MIN_LENGTH = 3;
    static final int MAX_PLAIN_DIGITS = 5;
    static final int MIN_LINE_LENGTH = 8;
    private static final int MAX_CHAIN = 64;
    private static final String OMITTED = "(further causes omitted)";
    private static final Pattern PERCENT_ESCAPE = Pattern.compile("%[0-9A-F]{2}");

    private final Map<String, String> placeholderByForm = new LinkedHashMap<>();
    /** A lookahead over all forms, longest first: finds, at every position, the longest form starting there. */
    private Pattern pattern;

    private SecretScrubber() {}

    public static SecretScrubber of(Map<String, String> secrets) {
        SecretScrubber scrubber = new SecretScrubber();
        secrets.forEach((name, value) -> {
            if (value == null
                    || value.length() < MIN_LENGTH
                    || value.matches("[0-9]{1," + MAX_PLAIN_DIGITS + "}")
                    || value.equals("true")
                    || value.equals("false")) {
                return;
            }
            String placeholder = "${secret_values." + name + "}";
            scrubber.addWritten(value, placeholder);
            String encoded = URLEncoder.encode(value, StandardCharsets.UTF_8);
            for (String form : List.of(encoded, encoded.replace("+", "%20"))) {
                scrubber.add(form, placeholder);
                scrubber.add(
                        PERCENT_ESCAPE.matcher(form).replaceAll(m -> m.group().toLowerCase(Locale.ROOT)), placeholder);
            }
            String[] lines = value.split("[\\r\\n]+");
            if (lines.length > 1) {
                for (String line : lines) {
                    if (line.trim().length() >= MIN_LINE_LENGTH) {
                        scrubber.addWritten(line.trim(), placeholder);
                    }
                }
            }
        });
        List<String> forms = new ArrayList<>(scrubber.placeholderByForm.keySet());
        forms.sort((a, b) -> Integer.compare(b.length(), a.length())); // longest first inside the alternation
        if (!forms.isEmpty()) {
            StringBuilder alternation = new StringBuilder();
            for (String form : forms) {
                alternation.append(alternation.length() == 0 ? "" : "|").append(Pattern.quote(form));
            }
            scrubber.pattern = Pattern.compile("(?=(" + alternation + "))");
        }
        return scrubber;
    }

    /** {@code text} as a definition can contain it and as parsers and JSON writers print it. */
    private void addWritten(String text, String placeholder) {
        for (String form : List.of(text, text.replace("'", "''"), text.replace("`", "``"), text.replace("\"", "\"\""))) {
            add(form, placeholder);
            add(parserEscaped(form), placeholder);
            add(jsonEscaped(form), placeholder);
        }
    }

    private void add(String form, String placeholder) {
        if (form.length() >= MIN_LENGTH) {
            placeholderByForm.putIfAbsent(form, placeholder);
        }
    }

    /** How the SQL parser prints a token in "Encountered ..." messages (JavaCC's add_escapes). */
    static String parserEscaped(String s) {
        StringBuilder out = new StringBuilder();
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '\b': out.append("\\b"); break;
                case '\t': out.append("\\t"); break;
                case '\n': out.append("\\n"); break;
                case '\f': out.append("\\f"); break;
                case '\r': out.append("\\r"); break;
                case '"': out.append("\\\""); break;
                case '\'': out.append("\\'"); break;
                case '\\': out.append("\\\\"); break;
                default:
                    if (c < 0x20 || c > 0x7e) {
                        String hex = "0000" + Integer.toString(c, 16);
                        out.append("\\u").append(hex.substring(hex.length() - 4));
                    } else {
                        out.append(c);
                    }
            }
        }
        return out.toString();
    }

    static String jsonEscaped(String s) {
        StringBuilder out = new StringBuilder();
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '\b': out.append("\\b"); break;
                case '\t': out.append("\\t"); break;
                case '\n': out.append("\\n"); break;
                case '\f': out.append("\\f"); break;
                case '\r': out.append("\\r"); break;
                case '"': out.append("\\\""); break;
                case '\\': out.append("\\\\"); break;
                default:
                    if (c < 0x20) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
            }
        }
        return out.toString();
    }

    /** {@code text} with every secret value replaced by its placeholder; null stays null. */
    public String scrub(String text) {
        if (text == null || pattern == null) {
            return text;
        }
        List<Region> regions = regions(text);
        if (regions.isEmpty()) {
            return text;
        }
        StringBuilder out = new StringBuilder();
        int from = 0;
        for (Region region : regions) {
            out.append(text, from, region.start);
            region.placeholders.forEach(out::append);
            from = region.end;
        }
        return out.append(text, from, text.length()).toString();
    }

    /** A stretch of text covered by one secret value, or by several that overlap. */
    private static final class Region {
        final int start;
        int end;
        final List<String> placeholders = new ArrayList<>();

        Region(int start, int end, String placeholder) {
            this.start = start;
            this.end = end;
            placeholders.add(placeholder);
        }
    }

    /**
     * Where secret values are in {@code text}, in order and not overlapping. An occurrence that
     * lies inside a placeholder is not one: {@code password} in {@code ${secret_values.sr_password}}
     * is the name of a setting.
     */
    private List<Region> regions(String text) {
        List<int[]> placeholders = new ArrayList<>();
        Matcher token = SecretPlaceholders.PATTERN.matcher(text);
        while (token.find()) {
            placeholders.add(new int[] {token.start(), token.end()});
        }
        List<Region> regions = new ArrayList<>();
        int next = 0; // first placeholder that ends after the current position
        Matcher m = pattern.matcher(text);
        while (m.find()) { // a lookahead, so every position is tried
            int start = m.start(1);
            int end = m.end(1);
            while (next < placeholders.size() && placeholders.get(next)[1] <= start) {
                next++;
            }
            if (next < placeholders.size() && placeholders.get(next)[0] <= start && end <= placeholders.get(next)[1]) {
                continue;
            }
            String placeholder = placeholderByForm.get(m.group(1));
            Region last = regions.isEmpty() ? null : regions.get(regions.size() - 1);
            if (last == null || start >= last.end) {
                regions.add(new Region(start, end, placeholder));
            } else if (end > last.end) { // overlaps the previous value and reaches further
                last.end = end;
                if (!last.placeholders.get(last.placeholders.size() - 1).equals(placeholder)) {
                    last.placeholders.add(placeholder);
                }
            }
        }
        return regions;
    }

    private boolean clean(String text) {
        return text == null || pattern == null || regions(text).isEmpty();
    }

    /** {@code t} itself when its printed form contains no secret value, otherwise a scrubbed copy. */
    public Throwable sanitize(Throwable t) {
        if (pattern == null) {
            return t;
        }
        try {
            if (clean(visibleText(t))) {
                return t;
            }
            Throwable copy = copy(t, new IdentityHashMap<>(), 0);
            if (clean(visibleText(copy))) {
                return copy;
            }
        } catch (RuntimeException | StackOverflowError e) {
            // an exception in the chain that cannot be inspected: fall through to the bare one
        }
        Scrubbed bare = new Scrubbed(
                t.getClass().getName(),
                "The launcher failed and the message is withheld, because a secret value could not be removed"
                        + " from it. The stack trace shows where it failed.");
        bare.setStackTrace(t.getStackTrace());
        return bare;
    }

    private static final Pattern FRAME = Pattern.compile("(?m)^\\s*(?:at \\S.*|\\.\\.\\. \\d+ (?:more|common frames omitted).*)$");
    /** Words that printStackTrace and {@link #copy} add themselves; a value such as "used" would match them. */
    private static final Pattern PRINTER_WORDS =
            Pattern.compile("(?m)^\\s*(?:Caused by: |Suppressed: )|\\[CIRCULAR REFERENCE: ");

    /**
     * Everything a log shows of {@code t} that can carry a value: the printed stack trace without
     * its frame lines, and every message in the chain. Class names are taken out, because they
     * are not secret and a value such as a user name {@code flink} would otherwise match
     * {@code org.apache.flink...} in every exception.
     */
    private static String visibleText(Throwable t) {
        StringWriter printed = new StringWriter();
        t.printStackTrace(new PrintWriter(printed));
        StringBuilder out = new StringBuilder(
                PRINTER_WORDS.matcher(FRAME.matcher(printed.toString()).replaceAll("")).replaceAll(""));
        List<String> classNames = new ArrayList<>();
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        List<Throwable> todo = new ArrayList<>(List.of(t));
        while (!todo.isEmpty() && seen.size() < 4 * MAX_CHAIN) {
            Throwable next = todo.remove(todo.size() - 1);
            if (next == null || !seen.add(next)) {
                continue;
            }
            classNames.add(next instanceof Scrubbed ? ((Scrubbed) next).originalClass() : next.getClass().getName());
            out.append('\n').append(next.getMessage()).append('\n').append(next.getLocalizedMessage()).append('\n').append(next);
            todo.add(next.getCause());
            Collections.addAll(todo, next.getSuppressed());
        }
        String text = out.toString().replace(OMITTED, "");
        classNames.sort((a, b) -> Integer.compare(b.length(), a.length()));
        for (String name : classNames) {
            text = text.replace(name, "");
        }
        return text;
    }

    private Throwable copy(Throwable t, Map<Throwable, Throwable> done, int depth) {
        if (t == null) {
            return null;
        }
        Throwable existing = done.get(t);
        if (existing != null) {
            return existing;
        }
        if (depth >= MAX_CHAIN) {
            return new Scrubbed(t.getClass().getName(), OMITTED);
        }
        Scrubbed copy = new Scrubbed(t.getClass().getName(), scrub(t.getMessage()));
        done.put(t, copy);
        copy.setStackTrace(t.getStackTrace());
        Throwable cause = copy(t.getCause(), done, depth + 1);
        if (cause != null && cause != copy) {
            copy.initCause(cause);
        }
        for (Throwable s : t.getSuppressed()) {
            Throwable suppressed = copy(s, done, depth + 1);
            if (suppressed != null && suppressed != copy) {
                copy.addSuppressed(suppressed);
            }
        }
        return copy;
    }

    /** Stands in for an exception whose message contained a secret value; prints the original class name. */
    public static final class Scrubbed extends RuntimeException {
        private static final long serialVersionUID = 1L;
        private final String originalClass;

        Scrubbed(String originalClass, String message) {
            super(message);
            this.originalClass = originalClass;
        }

        public String originalClass() {
            return originalClass;
        }

        @Override
        public String toString() {
            return getMessage() == null ? originalClass : originalClass + ": " + getMessage();
        }
    }
}
