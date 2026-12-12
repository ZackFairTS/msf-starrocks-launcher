package io.github.zackfairts.msf.launcher.cdc;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * Builds the column definition of a StarRocks {@code ALTER TABLE ... MODIFY COLUMN} that changes only
 * the type of a column.
 *
 * <p>StarRocks refuses a MODIFY COLUMN that leaves out the default the column has ("Can not change
 * default value") or that turns a nullable column into NOT NULL ("Can not change from nullable to
 * non-nullable"). Flink CDC 3.7.0 sends the new type and the nullability of the source column and
 * nothing else, so a type change of a column with a default fails forever and the job loops on
 * restarts. The definition built here carries over what the target column already has.
 */
public final class ModifyColumn {
    /** Defaults StarRocks may store as an expression; an expression is written without quotes. */
    private static final Pattern TIMESTAMP_DEFAULT =
            Pattern.compile("current_timestamp(\\(\\d*\\))?", Pattern.CASE_INSENSITIVE);
    private static final Pattern FUNCTION_DEFAULT =
            Pattern.compile("\\(?\\s*(uuid|uuid_numeric)\\(\\)\\s*\\)?", Pattern.CASE_INSENSITIVE);

    private ModifyColumn() {}

    /**
     * The definitions to try, most likely first. There is more than one only when the default of
     * the target column can be read in two ways: information_schema reports the expression
     * {@code uuid()} and the string {@code "uuid()"} with the same text.
     *
     * @param name column name
     * @param newType the complete new type, for example {@code VARCHAR(192)}
     * @param sourceNullable whether the changed source column accepts NULL
     * @param targetNullable whether the StarRocks column accepts NULL now
     * @param targetDefault the default of the StarRocks column as information_schema reports it, or
     *     null when it has none
     * @param targetDataType DATA_TYPE of the StarRocks column in information_schema, for example
     *     {@code datetime}; may be null
     * @param targetComment the comment of the StarRocks column, or null
     */
    public static List<String> definitions(String name, String newType, boolean sourceNullable, boolean targetNullable,
                                           String targetDefault, String targetDataType, String targetComment) {
        StringBuilder head = new StringBuilder();
        head.append('`').append(name.replace("`", "``")).append("` ").append(newType);
        // A nullable column can never become NOT NULL; a NOT NULL column may become nullable.
        head.append(targetNullable || sourceNullable ? " NULL" : " NOT NULL");
        String tail = targetComment != null && !targetComment.isEmpty() ? " COMMENT " + quote(targetComment) : "";
        if (targetDefault == null) {
            return Collections.singletonList(head + tail);
        }
        List<String> out = new ArrayList<>();
        for (String form : defaultForms(targetDefault, targetDataType)) {
            out.add(head + " DEFAULT " + form + tail);
        }
        return out;
    }

    /** The DEFAULT clause values to try for a default reported by information_schema, most likely first. */
    static List<String> defaultForms(String value, String targetDataType) {
        String trimmed = value.trim();
        String quoted = quote(value);
        if (TIMESTAMP_DEFAULT.matcher(trimmed).matches()) {
            String expression = trimmed.toUpperCase(Locale.ROOT);
            boolean time = targetDataType != null && targetDataType.toLowerCase(Locale.ROOT).startsWith("datetime");
            // only a DATETIME column can have the expression; elsewhere the text is a string
            return time ? Arrays.asList(expression, quoted) : Arrays.asList(quoted, expression);
        }
        if (FUNCTION_DEFAULT.matcher(trimmed).matches()) {
            String function = trimmed.replaceAll("[()\\s]", "").toLowerCase(Locale.ROOT);
            return Arrays.asList("(" + function + "())", quoted);
        }
        return Collections.singletonList(quoted);
    }

    static String quote(String value) {
        return '"' + escape(value) + '"';
    }

    /** Escapes a value for use inside a double-quoted StarRocks string. */
    public static String escape(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
