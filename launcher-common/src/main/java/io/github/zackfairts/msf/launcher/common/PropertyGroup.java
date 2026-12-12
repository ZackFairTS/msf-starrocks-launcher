package io.github.zackfairts.msf.launcher.common;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;

import com.amazonaws.services.kinesisanalytics.runtime.KinesisAnalyticsRuntime;

/**
 * One runtime property group of a Managed Service for Apache Flink application.
 *
 * <p>On MSF the groups come from the application's runtime properties. Outside MSF (local runs
 * and tests) set the environment variable {@value #LOCAL_PROPERTIES_ENV} to a JSON file in the
 * same format MSF writes, a list of {@code {"PropertyGroupId": ..., "PropertyMap": {...}}}.
 */
public final class PropertyGroup {
    public static final String LOCAL_PROPERTIES_ENV = "MSF_LAUNCHER_PROPERTIES";

    private final String name;
    private final Properties properties;

    private PropertyGroup(String name, Properties properties) {
        this.name = name;
        this.properties = properties;
    }

    /** Loads all runtime property groups for this application. */
    public static Map<String, Properties> loadAll() throws IOException {
        String local = System.getenv(LOCAL_PROPERTIES_ENV);
        Map<String, Properties> groups =
                local == null || local.isBlank()
                        ? KinesisAnalyticsRuntime.getApplicationProperties()
                        : KinesisAnalyticsRuntime.getApplicationProperties(local);
        return groups == null ? Collections.emptyMap() : groups;
    }

    public static PropertyGroup required(Map<String, Properties> groups, String name) {
        Properties properties = groups.get(name);
        if (properties == null) {
            throw new IllegalArgumentException(
                    "Missing runtime property group '" + name + "'. Add it under Runtime properties"
                            + " (Group ID is case-sensitive).");
        }
        return new PropertyGroup(name, properties);
    }

    public static Optional<PropertyGroup> optional(Map<String, Properties> groups, String name) {
        Properties properties = groups.get(name);
        return properties == null ? Optional.empty() : Optional.of(new PropertyGroup(name, properties));
    }

    public static PropertyGroup of(String name, Properties properties) {
        return new PropertyGroup(name, properties);
    }

    public String name() {
        return name;
    }

    public String required(String key) {
        return optional(key)
                .orElseThrow(
                        () ->
                                new IllegalArgumentException(
                                        "Missing runtime property '" + key + "' in group '" + name + "'"));
    }

    public Optional<String> optional(String key) {
        String value = properties.getProperty(key);
        if (value == null || value.trim().isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(value.trim());
    }

    /** A comma-separated property, with blanks removed. Empty when the key is absent. */
    public List<String> list(String key) {
        List<String> values = new ArrayList<>();
        optional(key)
                .ifPresent(
                        raw -> {
                            for (String part : raw.split(",")) {
                                if (!part.trim().isEmpty()) {
                                    values.add(part.trim());
                                }
                            }
                        });
        return values;
    }
}
