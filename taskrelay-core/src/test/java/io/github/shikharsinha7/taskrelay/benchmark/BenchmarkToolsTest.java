package io.github.shikharsinha7.taskrelay.benchmark;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.sql.Statements;
import java.io.File;
import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.MatchResult;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import javax.tools.ToolProvider;
import jdk.jfr.Recording;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The two programs in scripts/bench that turn a run into numbers. The benchmark doesn't run on CI, but whether it can add up is tested here. */
class BenchmarkToolsTest {

    private static final Path SCRIPT = Path.of("../scripts/bench.sh");

    @TempDir
    private static Path compiled;

    @TempDir
    private Path folder;

    @BeforeAll
    static void compile() {
        int result = ToolProvider.getSystemJavaCompiler().run(null, null, null, "-d", compiled.toString(), "../scripts/bench/Claims.java",
                "../scripts/bench/Report.java");
        assertThat(result).isZero();
    }

    @BeforeEach
    void anEnvironment() throws IOException {
        Files.createDirectory(folder.resolve("runs"));
        Files.writeString(folder.resolve("environment.txt"), "commit: abc\n");
    }

    @Test
    void aCellIsTheMedianWithTheLowestAndTheHighest() throws Exception {
        run("work20-4x5", 1, "jobs_per_s|1210.4", "claimBatch:p99_ms|2.5");
        run("work20-4x5", 2, "jobs_per_s|990", "claimBatch:p99_ms|2.5");
        run("work20-4x5", 3, "jobs_per_s|1000", "claimBatch:p99_ms|2.5");

        assertThat(report()).isZero();

        assertThat(results()).contains("| 20 ms | 4 x 5 | 1,000/s | 1,000 (990-1,210) |").contains("| 2.50 | 0 | 0 | 0 | 3 |").contains("commit: abc")
                .contains("In all: 3 runs, 30 jobs, 0 lost, 0 effects twice, 0 violations.");
        assertThat(Files.readString(folder.resolve("results.csv"))).contains("work20-4x5,2,,jobs_per_s,990\n");
    }

    /** One bad run out of three would disappear in a median. */
    @Test
    void whatMustBeZeroIsAddedUpAndEndsRed() throws Exception {
        run("work0-1x5", 1);
        run("work0-1x5", 2, "lost|1");
        run("work0-1x5", 3, "violations|2");
        run("work0-2x5", 1);

        assertThat(report()).isEqualTo(1);

        assertThat(results()).containsPattern("0 ms \\| 1 x 5 .*\\| 1 \\| 0 \\| 2 \\| 3 \\|\n").containsPattern("0 ms \\| 2 x 5 .*\\| 0 \\| 0 \\| 0 \\| 1 \\|\n")
                .contains("In all: 4 runs, 40 jobs, 1 lost, 0 effects twice, 2 violations.").doesNotContain("4 x 5 |");
    }

    @ParameterizedTest
    @ValueSource(strings = {"lost", "duplicate_effects", "violations"})
    void eachOfTheThreeIsEnough(String what) throws Exception {
        run("work0-1x5", 1, what + "|1");

        assertThat(report()).isEqualTo(1);
    }

    /** The queue is there for these, so the result is right. But no handler of the benchmark fails on purpose. */
    @Test
    void anAttemptThatFailedIsToldButIsNoWrongResult() throws Exception {
        run("waiting-16x1", 1, "failed_attempts|0");
        run("waiting-16x1", 2, "failed_attempts|3");
        run("waiting-16x1", 3); // from before the script counted them

        assertThat(report()).isZero();

        assertThat(results()).contains("tried again or wait for that (`runs/*.failures` say why): waiting-16x1, round 2: 3.");
        assertThat(java("Report", "line", folder.resolve("runs/waiting-16x1.2.csv").toString())).containsExactly("0 lost, 0 twice, 0 violations, 3 failed attempts");
        assertThat(java("Report", "line", folder.resolve("runs/waiting-16x1.1.csv").toString())).containsExactly("0 lost, 0 twice, 0 violations");
    }

    @Test
    void aRunThatNeverAskedWhetherItWasRightIsWrong() throws Exception {
        Files.writeString(folder.resolve("runs/work0-1x5.1.csv"), "jobs_per_s|5000\n");

        assertThat(report()).isEqualTo(1);
    }

    @Test
    void whatHappenedOverTimeIsTheMedianOfEachStep() throws Exception {
        for (int round = 1; round <= 3; round++) {
            run("bloat-held", round);
            Files.writeString(folder.resolve("runs/bloat-held." + round + ".series"), "0|jobs_per_s|" + 1000 * round + "\n10|jobs_per_s|" + 100 * round + "\n");
        }

        assertThat(report()).isZero();

        assertThat(results()).contains("|  | 0 s | 10 s |").contains("| held | 2,000 (1,000-3,000) | 200 (100-300) |");
    }

    /** Percentiles of all calls within the time that was measured, and of no others. */
    @Test
    void theClaimsAreReadFromWhatTheJvmHasWrittenDown() throws Exception {
        Instant from;
        Instant to;
        try (Recording recording = new Recording()) {
            recording.enable("jdk.MethodTrace").with("filter", BenchmarkToolsTest.class.getName() + "::claimBatch").withThreshold(Duration.ZERO).withoutStackTrace();
            recording.start();
            claimBatch(200); // before the time
            from = Instant.now();
            for (int i = 0; i < 50; i++) {
                claimBatch(i < 49 ? 0 : 60); // the 99th percentile of 50 is the slowest one
            }
            to = Instant.now();
            Thread.sleep(2);
            claimBatch(200); // after it
            recording.stop();
            recording.dump(folder.resolve("runs/worker.jfr"));
        }

        List<String> printed = java("Claims", folder.resolve("runs").toString(), seconds(from), seconds(to));

        assertThat(printed).first().isEqualTo("claimBatch|count|50");
        assertThat(number(printed, "claimBatch|p50_ms|")).isLessThan(20);
        assertThat(number(printed, "claimBatch|p99_ms|")).isBetween(60.0, 190.0);
        assertThat(number(printed, "claimBatch|max_ms|")).isBetween(60.0, 190.0);
    }

    /** If one of them is renamed, the JVM traces nothing, and says nothing. */
    @Test
    void theMethodsThatAreTracedExist() throws IOException {
        String script = Files.readString(SCRIPT);
        List<String> traced = List.of(found(script, "for method in ([\\w ]+); do BENCH_TRACE").getFirst().split(" "));

        assertThat(script).contains(Statements.class.getName() + "::$method");
        assertThat(traced).hasSize(3).isSubsetOf(Stream.of(Statements.class.getMethods()).map(Method::getName).toList());
    }

    /** A run that the report doesn't know would take its time and never be seen. */
    @Test
    void theReportKnowsEveryRun() throws IOException {
        List<String> runs = found(Files.readString(SCRIPT), "(?m)^([a-z0-9]+(?:-[a-z0-9]+)*) (?:\\$|\\d)");

        assertThat(runs).hasSizeGreaterThan(20).doesNotHaveDuplicates();
        assertThat(Files.readString(Path.of("../scripts/bench/Report.java"))).contains(runs.stream().map(name -> '"' + name + '"').toList());
    }

    private static void claimBatch(long millis) throws InterruptedException {
        Thread.sleep(millis);
    }

    /** With ten jobs and nothing wrong, unless these numbers say something else. */
    private void run(String name, int round, String... numbers) throws IOException {
        List<String> lines = new ArrayList<>(List.of("lost|0", "duplicate_effects|0", "violations|0", "jobs_checked|10", "seconds|25"));
        lines.addAll(List.of(numbers)); // the last one counts
        Files.write(folder.resolve("runs/" + name + "." + round + ".csv"), lines);
    }

    private int report() throws Exception {
        return start("Report", "all", folder.toString()).waitFor();
    }

    private String results() throws IOException {
        return Files.readString(folder.resolve("results.md"));
    }

    private static List<String> java(String program, String... arguments) throws Exception {
        Process process = start(program, arguments);
        List<String> printed = process.inputReader().readAllLines();
        assertThat(process.waitFor()).isZero();
        return printed;
    }

    private static Process start(String program, String... arguments) throws IOException {
        List<String> command = new ArrayList<>(List.of(System.getProperty("java.home") + File.separator + "bin" + File.separator + "java",
                "-XX:TieredStopAtLevel=1", "-cp", compiled.toString(), program));
        command.addAll(List.of(arguments));
        return new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.DISCARD).start();
    }

    private static List<String> found(String text, String pattern) {
        return Pattern.compile(pattern).matcher(text).results().map((MatchResult match) -> match.group(1)).toList();
    }

    private static double number(List<String> lines, String prefix) {
        return Double.parseDouble(lines.stream().filter(line -> line.startsWith(prefix)).findFirst().orElseThrow().substring(prefix.length()));
    }

    private static String seconds(Instant time) {
        return "%d.%09d".formatted(time.getEpochSecond(), time.getNano());
    }
}
