package io.github.zackfairts.msf.launcher.common;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.function.Function;

import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.protocols.jsoncore.JsonNode;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClientBuilder;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueRequest;
import software.amazon.awssdk.services.secretsmanager.model.SecretsManagerException;

/**
 * Values for {@code ${secret_values.NAME}} placeholders, read from AWS Secrets Manager.
 *
 * <p>Runtime property group {@value #GROUP}:
 *
 * <ul>
 *   <li>{@code secretIds}: comma-separated secret names or ARNs. Each secret must hold a JSON
 *       object; every top-level key becomes a placeholder name. Keys that the job definition does
 *       not use are ignored, whatever their value.
 *   <li>{@code region} (optional): Secrets Manager region, defaults to the application's region.
 * </ul>
 *
 * <p>Secrets Manager is only called when the job definition contains placeholders.
 */
public final class SecretValues {
    public static final String GROUP = "SecretValues";
    public static final String SECRET_IDS = "secretIds";
    public static final String REGION = "region";

    private SecretValues() {}

    /** Loads values for {@code names}; returns an empty map when there is nothing to resolve. */
    public static Map<String, String> loadFor(Set<String> names, Map<String, Properties> groups) {
        if (names.isEmpty()) {
            return Collections.emptyMap();
        }
        Optional<PropertyGroup> group = PropertyGroup.optional(groups, GROUP);
        List<String> ids = group.map(g -> g.list(SECRET_IDS)).orElse(List.of());
        if (ids.isEmpty()) {
            throw new IllegalArgumentException(
                    "The job definition uses secret placeholder(s) " + names
                            + " but runtime property " + GROUP + "." + SECRET_IDS + " is not set.");
        }
        SecretsManagerClientBuilder builder =
                SecretsManagerClient.builder().httpClientBuilder(UrlConnectionHttpClient.builder());
        group.flatMap(g -> g.optional(REGION)).map(Region::of).ifPresent(builder::region);
        try (SecretsManagerClient client = builder.build()) {
            Map<String, String> values =
                    merge(names, ids, id -> {
                        try {
                            return client.getSecretValue(GetSecretValueRequest.builder().secretId(id).build())
                                    .secretString();
                        } catch (SecretsManagerException e) {
                            throw new IllegalStateException(
                                    "Cannot read secret '" + id + "' listed in " + GROUP + "." + SECRET_IDS + ": "
                                            + e.getMessage(),
                                    e);
                        }
                    });
            SecretPlaceholders.requireAll(names, values);
            return values;
        }
    }

    /** Parses and merges the JSON secrets, keeping every key. */
    static Map<String, String> merge(List<String> ids, Function<String, String> fetch) {
        return merge(null, ids, fetch);
    }

    /**
     * Parses and merges the JSON secrets. Only the keys in {@code names} are kept and checked (all
     * keys when {@code names} is null): a used key must be a string, number or boolean, and must
     * not have two different values in two secrets. Unused keys never fail the job, so secrets
     * that share key names such as {@code username} and {@code password} can be listed together
     * as long as the definition does not use those names.
     */
    static Map<String, String> merge(Set<String> names, List<String> ids, Function<String, String> fetch) {
        Map<String, String> values = new LinkedHashMap<>();
        Map<String, String> origin = new LinkedHashMap<>();
        for (String id : ids) {
            String secretString = fetch.apply(id);
            if (secretString == null) {
                throw new IllegalArgumentException("Secret " + id + " has no SecretString (binary secrets are not supported)");
            }
            JsonNode node;
            try {
                node = JsonNode.parser().parse(secretString);
            } catch (RuntimeException e) {
                throw new IllegalArgumentException("Secret " + id + " is not a JSON object of key/value pairs");
            }
            if (node == null || !node.isObject()) { // the parser returns null for blank text
                throw new IllegalArgumentException("Secret " + id + " is not a JSON object of key/value pairs");
            }
            for (Map.Entry<String, JsonNode> entry : node.asObject().entrySet()) {
                if (names != null && !names.contains(entry.getKey())) {
                    continue;
                }
                JsonNode v = entry.getValue();
                String value;
                if (v.isString()) {
                    value = v.asString();
                } else if (v.isNumber()) {
                    value = v.asNumber();
                } else if (v.isBoolean()) {
                    value = String.valueOf(v.asBoolean());
                } else {
                    throw new IllegalArgumentException(
                            "Secret " + id + " key '" + entry.getKey() + "' must be a string, number or boolean");
                }
                String previous = values.putIfAbsent(entry.getKey(), value);
                if (previous != null && !previous.equals(value)) {
                    throw new IllegalArgumentException(
                            "Secret key '" + entry.getKey() + "' has different values in " + origin.get(entry.getKey())
                                    + " and " + id + ". Rename the key in one of them and use the new name in"
                                    + " the job definition.");
                }
                origin.putIfAbsent(entry.getKey(), id);
            }
        }
        return values;
    }
}
