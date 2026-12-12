import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Fails the build unless the shaded JAR contains the launcher's copy of the StarRocks pipeline
 * catalog class (the one whose MODIFY COLUMN keeps the default of the target column), and not the
 * class of the same name from Flink CDC. Also fails when a signature file of a dependency is in the
 * JAR.
 *
 * <pre>java build/CheckPatchedCatalog.java path/to/shaded.jar</pre>
 */
public final class CheckPatchedCatalog {
    static final String ENTRY = "org/apache/flink/cdc/connectors/starrocks/sink/StarRocksEnrichedCatalog.class";
    static final String MARKER = "msf-starrocks-launcher: MODIFY COLUMN keeps the default";

    public static void main(String[] args) throws IOException {
        Path jar = Path.of(args[0]);
        try (FileSystem fs = FileSystems.newFileSystem(jar, (ClassLoader) null)) {
            Path entry = fs.getPath(ENTRY);
            if (!Files.exists(entry)) {
                throw new IllegalStateException(jar + " does not contain " + ENTRY);
            }
            String text = new String(Files.readAllBytes(entry), StandardCharsets.ISO_8859_1);
            if (!text.contains(MARKER)) {
                throw new IllegalStateException(ENTRY + " in " + jar.getFileName() + " is the upstream class."
                        + " Check the shade filter in cdc-yaml-launcher/pom.xml: with the upstream class a"
                        + " type change of a StarRocks column that has a default stops the pipeline.");
            }
            // A signature file of a dependency makes the JVM reject the whole shaded JAR
            // ("Invalid signature file digest for Manifest main attributes").
            try (java.util.stream.Stream<Path> metaInf = Files.list(fs.getPath("META-INF"))) {
                java.util.List<String> signatures = metaInf.map(x -> x.getFileName().toString())
                        .filter(n -> n.matches("(?i).*\\.(SF|DSA|RSA|EC)"))
                        .collect(java.util.stream.Collectors.toList());
                if (!signatures.isEmpty()) {
                    throw new IllegalStateException(jar.getFileName() + " contains signature files " + signatures
                            + ". The shade filters of the parent POM were lost; the JAR cannot be loaded.");
                }
            }
            System.out.println("The patched StarRocks catalog class is in " + jar.getFileName());
        }
    }
}
