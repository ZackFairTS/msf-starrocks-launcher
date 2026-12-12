package io.github.zackfairts.msf.launcher.common;

import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The {@code ${secret_values.NAME}} placeholder syntax used by job definitions migrated from
 * Alibaba Cloud Realtime Compute (its "variable management" feature).
 *
 * <p>Values are never logged. Every placeholder must resolve; the error message lists the
 * missing names only.
 */
public final class SecretPlaceholders {
    public static final Pattern PATTERN = Pattern.compile("\\$\\{secret_values\\.([A-Za-z0-9_.\\-]+)}");

    /**
     * Anything that looks like an attempt at a placeholder, valid or not: the word
     * {@code secret_values} (or {@code secret_value}, in any case) right after a {@code $} or an
     * opening brace, with only spaces and braces in between.
     */
    private static final Pattern ATTEMPT =
            Pattern.compile("(?i)[$\\{][\\s{]*secret_values?(?![A-Za-z0-9_])");
    private static final Pattern NAME_START = Pattern.compile("\\.?[A-Za-z0-9_.\\-]*");

    private SecretPlaceholders() {}

    /** The placeholder names in {@code text}; see {@link #names(String, int)}. */
    public static Set<String> names(String text) {
        return names(text, 0);
    }

    /**
     * The placeholder names in {@code text}. Text that starts like a placeholder but is not a valid
     * one (an empty or non-ASCII name, spaces, a missing or doubled brace, a missing {@code $},
     * upper case, {@code secret_value}) is an error; passing it on would hand the literal text to
     * the database as a host name or password. The message names the line when {@code firstLine},
     * the line {@code text} starts on, is positive. It repeats only the beginning of the attempt,
     * up to the end of the name: what follows on the line can be a credential.
     */
    public static Set<String> names(String text, int firstLine) {
        Matcher attempt = ATTEMPT.matcher(text);
        Matcher valid = PATTERN.matcher(text);
        while (attempt.find()) {
            if (valid.region(attempt.start(), text.length()).lookingAt()) {
                continue;
            }
            Matcher name = NAME_START.matcher(text).region(attempt.end(), text.length());
            String shown = attempt.group().replaceAll("\\s+", " ") + (name.lookingAt() ? name.group() : "");
            throw new IllegalArgumentException(
                    "Malformed secret placeholder"
                            + (firstLine > 0 ? " on line " + (firstLine + lineBreaks(text, 0, attempt.start())) : "")
                            + ", starting with " + shown + " . The form is ${secret_values.NAME} with NAME made of"
                            + " letters, digits, '_', '.' and '-', in lower case and with single braces.");
        }
        Set<String> names = new TreeSet<>();
        Matcher m = PATTERN.matcher(text);
        while (m.find()) {
            names.add(m.group(1));
        }
        return names;
    }

    /** Line breaks in {@code text[from, to)}: LF, CR LF, or a CR on its own. */
    public static int lineBreaks(CharSequence text, int from, int to) {
        int breaks = 0;
        for (int i = from; i < to; i++) {
            char c = text.charAt(i);
            if (c == '\n' || (c == '\r' && (i + 1 >= text.length() || text.charAt(i + 1) != '\n'))) {
                breaks++;
            }
        }
        return breaks;
    }

    /**
     * Replaces every placeholder in {@code text}. Each value is passed through {@code escape}
     * first so that callers can quote it for the surrounding syntax.
     */
    public static String resolve(String text, Map<String, String> values, UnaryOperator<String> escape) {
        requireAll(names(text), values);
        Matcher m = PATTERN.matcher(text);
        StringBuilder out = new StringBuilder();
        while (m.find()) {
            m.appendReplacement(out, Matcher.quoteReplacement(escape.apply(values.get(m.group(1)))));
        }
        m.appendTail(out);
        return out.toString();
    }

    public static void requireAll(Set<String> names, Map<String, String> values) {
        Set<String> missing = new TreeSet<>(names);
        missing.removeAll(values.keySet());
        if (!missing.isEmpty()) {
            throw new IllegalArgumentException(
                    "No value for secret placeholder(s) " + missing
                            + ". Add these keys to a Secrets Manager secret listed in SecretValues.secretIds.");
        }
    }
}
