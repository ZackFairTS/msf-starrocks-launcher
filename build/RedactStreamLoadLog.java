import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Stops the StarRocks stream load SDK from logging the HTTP Basic credentials.
 *
 * <p>{@code DefaultStreamLoader.start()} logs, at INFO, its default request headers. They include
 * {@code Authorization: Basic base64(user:password)}, so every TaskManager writes the StarRocks
 * password to the application log. MSF does not let an application change the Log4j configuration,
 * so the log statement itself is changed: the second <code>{}</code> of its format string is
 * replaced by a fixed text, and SLF4J then ignores the argument holding the headers. Only that
 * one string constant of the class file changes; no code is added or removed.
 *
 * <p>The build fails if the statement is not found, so a connector upgrade cannot silently bring
 * the leak back.
 *
 * <pre>java build/RedactStreamLoadLog.java path/to/shaded.jar</pre>
 */
public final class RedactStreamLoadLog {
    static final String ENTRY = "com/starrocks/data/load/stream/DefaultStreamLoader.class";
    static final String LEAK = "defaultHeaders : {}";
    static final String SAFE = "defaultHeaders : <redacted>";

    public static void main(String[] args) throws IOException {
        Path jar = Path.of(args[0]);
        try (FileSystem fs = FileSystems.newFileSystem(jar, (ClassLoader) null)) {
            Path entry = fs.getPath(ENTRY);
            if (!Files.exists(entry)) {
                throw new IllegalStateException(jar + " does not contain " + ENTRY);
            }
            byte[] original = Files.readAllBytes(entry);
            int[] counts = new int[2];
            byte[] patched = patch(original, counts);
            if (counts[0] == 1) {
                Files.write(entry, patched);
                System.out.println("Redacted the stream load header log in " + jar.getFileName());
            } else if (counts[0] == 0 && counts[1] == 1) {
                System.out.println("Stream load header log already redacted in " + jar.getFileName());
            } else {
                throw new IllegalStateException("Expected exactly one '" + LEAK + "' log format in " + ENTRY
                        + " but found " + counts[0] + ". The connector changed: check how it logs the"
                        + " stream load headers before releasing this JAR.");
            }
        }
    }

    /** Rewrites the constant pool; counts[0] = replaced constants, counts[1] = already safe ones. */
    static byte[] patch(byte[] classFile, int[] counts) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(classFile));
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(classFile.length + 16);
        DataOutputStream out = new DataOutputStream(bytes);
        if (in.readInt() != 0xCAFEBABE) {
            throw new IllegalStateException("Not a class file");
        }
        out.writeInt(0xCAFEBABE);
        out.writeInt(in.readInt()); // minor and major version
        int count = in.readUnsignedShort();
        out.writeShort(count);
        for (int i = 1; i < count; i++) {
            int tag = in.readUnsignedByte();
            out.writeByte(tag);
            switch (tag) {
                case 1: // Utf8
                    String value = in.readUTF();
                    if (value.contains(LEAK)) {
                        value = value.replace(LEAK, SAFE);
                        counts[0]++;
                    } else if (value.contains(SAFE)) {
                        counts[1]++;
                    }
                    out.writeUTF(value);
                    break;
                case 3: case 4: case 9: case 10: case 11: case 12: case 17: case 18:
                    copy(in, out, 4);
                    break;
                case 5: case 6: // long and double take two pool slots
                    copy(in, out, 8);
                    i++;
                    break;
                case 7: case 8: case 16: case 19: case 20:
                    copy(in, out, 2);
                    break;
                case 15:
                    copy(in, out, 3);
                    break;
                default:
                    throw new IllegalStateException("Unknown constant pool tag " + tag);
            }
        }
        out.write(in.readAllBytes()); // nothing after the pool refers to byte offsets inside it
        return bytes.toByteArray();
    }

    private static void copy(DataInputStream in, DataOutputStream out, int n) throws IOException {
        out.write(in.readNBytes(n));
    }
}
