import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironmentFactory;

/**
 * Runs a launcher JAR the way MSF does.
 *
 * <ul>
 *   <li>Class loading: the system class path holds only the Flink runtime and the application
 *       JAR gets its own class loader. Putting the JAR on {@code java -cp} instead makes Flink
 *       load {@code org.apache.flink.*} classes parent-first and connector classes twice, which
 *       fails with ClassCastException in the task.
 *   <li>User code: the JAR is registered as the job's user-code JAR ({@code pipeline.jars}), as
 *       in MSF's application mode, so the JobManager and TaskManagers can load its classes.
 *   <li>Environment: like MSF, the application receives an environment with checkpointing
 *       already enabled (default 5s here, {@code -Dcheckpoint.interval=...} to change). Sinks
 *       that commit on checkpoints, such as the CDC StarRocks sink, write nothing without it.
 * </ul>
 *
 * <pre>java -cp "$FLINK_RUNTIME_CP:classes" LocalRunner app.jar com.example.Main</pre>
 */
public final class LocalRunner {
    public static void main(String[] args) throws Exception {
        URL jar = Path.of(args[0]).toAbsolutePath().toUri().toURL();
        Configuration base = new Configuration();
        // MSF runs in application mode, where the application JAR is the job's user-code JAR.
        base.setString("pipeline.jars", jar.toString());
        base.setString("execution.checkpointing.interval", System.getProperty("checkpoint.interval", "5s"));
        base.setString("parallelism.default", System.getProperty("parallelism", "1"));
        StreamExecutionEnvironmentFactory factory = conf -> {
            Configuration merged = new Configuration(base);
            merged.addAll(conf);
            merged.setString("execution.target", "local");
            merged.setString("execution.attached", "true");
            return new StreamExecutionEnvironment(merged);
        };
        Method init = StreamExecutionEnvironment.class.getDeclaredMethod(
                "initializeContextEnvironment", StreamExecutionEnvironmentFactory.class);
        init.setAccessible(true);
        init.invoke(null, factory);

        ClassLoader loader = new URLClassLoader(new URL[] {jar}, LocalRunner.class.getClassLoader());
        Thread.currentThread().setContextClassLoader(loader);
        Method main = Class.forName(args[1], true, loader).getMethod("main", String[].class);
        main.invoke(null, (Object) new String[0]);
    }
}
