package io.github.zackfairts.msf.launcher.cdc;

import java.util.Map;
import java.util.Properties;
import java.util.Set;

import io.github.zackfairts.msf.launcher.common.PropertyGroup;
import io.github.zackfairts.msf.launcher.common.S3TextObject;
import io.github.zackfairts.msf.launcher.common.SecretScrubber;
import io.github.zackfairts.msf.launcher.common.SecretValues;
import org.apache.flink.cdc.cli.CliExecutor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * MSF entry point that runs one Flink CDC pipeline YAML stored in S3.
 *
 * <p>Runtime properties:
 *
 * <ul>
 *   <li>{@code CdcPipeline.bucket}, {@code CdcPipeline.key}: where the YAML is. Optional
 *       {@code versionId} and {@code region}.
 *   <li>{@code SecretValues.secretIds}: Secrets Manager secrets for {@code ${secret_values.*}}
 *       placeholders. Only needed when the YAML uses placeholders.
 * </ul>
 *
 * <p>The YAML is read every time MSF runs {@code main}: on start, and again after every
 * application update, scaling action or maintenance restart. Without {@code versionId} an object
 * that was overwritten in S3 therefore takes effect at the next such restart, on top of the
 * existing state. Pin {@code versionId} in production; the start-up log line records the version,
 * ETag and SHA-256 that were actually used.
 *
 * <p>Exceptions that leave {@code main} pass through {@link SecretScrubber}.
 */
public final class CdcYamlApplication {
    static final String GROUP = "CdcPipeline";
    private static final Logger LOG = LoggerFactory.getLogger(CdcYamlApplication.class);

    private CdcYamlApplication() {}

    public static void main(String[] args) throws Exception {
        Map<String, Properties> groups = PropertyGroup.loadAll();
        S3TextObject source = S3TextObject.from(PropertyGroup.required(groups, GROUP));
        String yaml = source.read();

        Set<String> names = YamlSecrets.names(yaml);
        Map<String, String> secrets = SecretValues.loadFor(names, groups);
        LOG.info(
                "Loaded Flink CDC pipeline definition from {} ({} secret placeholder(s) resolved)",
                source.readDescription(),
                names.size());
        if (!source.versionPinned()) {
            LOG.warn(
                    "{}.versionId is not set: the latest object is read on every restart of the application,"
                            + " so a changed file takes effect without an application update.",
                    GROUP);
        }
        try {
            CliExecutor.main(new String[] {YamlSecrets.resolve(yaml, secrets)});
        } catch (Throwable t) {
            Throwable safe = SecretScrubber.of(secrets).sanitize(t);
            if (safe instanceof Error) {
                throw (Error) safe;
            }
            if (safe instanceof Exception) {
                throw (Exception) safe;
            }
            throw new RuntimeException(safe); // a Throwable that is neither; its text is already clean
        }
    }
}
