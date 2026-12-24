package io.github.shikharsinha7.taskrelay.mutants;

import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;

import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.junit.platform.engine.support.descriptor.MethodSource;
import org.junit.platform.launcher.LauncherDiscoveryRequest;
import org.junit.platform.launcher.TestIdentifier;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;
import org.junit.platform.launcher.listeners.TestExecutionSummary;

/**
 * The project's classes a second time, with another statements.sql. A test that runs in here is the same test, and the queue it
 * works on is the same code, except that one statement is wrong. Nothing in src/main has to know about this.
 *
 * <p>Each copy has its own static fields, so several can run at the same time.
 */
final class BrokenQueue extends ClassLoader {

    private static final String PROJECT = "io.github.shikharsinha7.taskrelay.";

    /** The one class that isn't copied, so that all of them share the PostgreSQL server that is running already. */
    private static final String SHARED = TestDatabase.class.getName();

    private static final String STATEMENTS = "io/github/shikharsinha7/taskrelay/sql/statements.sql";

    private final String sql;

    BrokenQueue(String sql) {
        super(BrokenQueue.class.getClassLoader());
        this.sql = sql;
    }

    @Override
    protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
        if (!name.startsWith(PROJECT) || name.startsWith(SHARED)) {
            return super.loadClass(name, resolve);
        }
        synchronized (getClassLoadingLock(name)) {
            Class<?> copy = findLoadedClass(name);
            return copy == null ? copyOf(super.loadClass(name, false)) : copy;
        }
    }

    private Class<?> copyOf(Class<?> original) throws ClassNotFoundException {
        String name = original.getName();
        try (InputStream file = getResourceAsStream(name.replace('.', '/') + ".class")) {
            byte[] code = file.readAllBytes();
            return defineClass(name, code, 0, code.length, original.getProtectionDomain());
        } catch (IOException e) {
            throw new ClassNotFoundException(name, e);
        }
    }

    @Override
    public InputStream getResourceAsStream(String name) {
        return name.equals(STATEMENTS)
                ? new ByteArrayInputStream(sql.getBytes(StandardCharsets.UTF_8))
                : super.getResourceAsStream(name);
    }

    /** Runs whole test classes. Returns the tests that failed, as "Class.method", and why. */
    Map<String, String> failuresOf(List<String> testClasses) {
        LauncherDiscoveryRequest request = LauncherDiscoveryRequestBuilder.request()
                .selectors(testClasses.stream().map(name -> selectClass(this, PROJECT + name)).toList())
                .build();
        SummaryGeneratingListener listener = new SummaryGeneratingListener();
        LauncherFactory.create().execute(request, listener);

        TestExecutionSummary summary = listener.getSummary();
        if (summary.getTestsFoundCount() == 0 || summary.getTestsStartedCount() < summary.getTestsFoundCount()) {
            throw new IllegalStateException("not every test in " + testClasses + " ran, so no failure would mean nothing");
        }
        Map<String, String> failures = new TreeMap<>();
        summary.getFailures().forEach(failure ->
                failures.merge(nameOf(failure.getTestIdentifier()), failure.getException().toString(), (one, other) -> one + "\n" + other));
        return failures;
    }

    private static String nameOf(TestIdentifier test) {
        return test.getSource().filter(MethodSource.class::isInstance).map(MethodSource.class::cast)
                .map(source -> source.getClassName().substring(source.getClassName().lastIndexOf('.') + 1) + "." + source.getMethodName())
                .orElse(test.getDisplayName());
    }
}
