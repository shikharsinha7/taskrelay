import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordingFile;

/**
 * Reads the workers' recordings, in which the JVM has written down each call of Statements.claimBatch, claimKeyed and heartbeat. So these
 * percentiles are of all calls and exact, unlike those of the histogram in /actuator/prometheus, whose first bucket ends at 1 ms.
 *
 * <pre>java Claims &lt;folder with *.jfr&gt; &lt;from&gt; &lt;to&gt; [seconds per step]</pre>
 *
 * The times are seconds since 1970. A call belongs to the time in which it began. Prints "claimBatch|p99_ms|1.234", and with steps
 * "claimBatch|15|p99_ms|1.234" for the step that begins 15 s after the first time.
 */
class Claims {

    private record Call(double at, double ms) {
    }

    public static void main(String[] args) throws IOException {
        double from = Double.parseDouble(args[1]);
        double to = Double.parseDouble(args[2]);
        double step = args.length > 3 ? Double.parseDouble(args[3]) : 0;
        Map<String, List<Call>> calls = new TreeMap<>();
        try (Stream<Path> files = Files.list(Path.of(args[0]))) {
            for (Path file : files.filter(name -> name.toString().endsWith(".jfr")).toList()) {
                read(file, from, to, calls);
            }
        }
        calls.forEach((method, all) -> {
            if (step == 0) {
                print(method + "|", all.stream().mapToDouble(Call::ms).sorted().toArray());
                return;
            }
            for (int second = 0; from + second < to; second += (int) step) {
                double begin = from + second;
                double[] these = all.stream().filter(call -> call.at() >= begin && call.at() < begin + step).mapToDouble(Call::ms).sorted().toArray();
                print(method + "|" + second + "|", these);
            }
        });
    }

    private static void read(Path file, double from, double to, Map<String, List<Call>> calls) throws IOException {
        try (RecordingFile recording = new RecordingFile(file)) {
            while (recording.hasMoreEvents()) {
                RecordedEvent event = recording.readEvent();
                if (!event.getEventType().getName().equals("jdk.MethodTrace")) {
                    continue;
                }
                Instant start = event.getStartTime();
                double at = start.getEpochSecond() + start.getNano() / 1e9;
                if (at >= from && at < to) {
                    String method = event.<jdk.jfr.consumer.RecordedMethod>getValue("method").getName();
                    calls.computeIfAbsent(method, _ -> new ArrayList<>()).add(new Call(at, event.getDuration().toNanos() / 1e6));
                }
            }
        }
    }

    private static void print(String prefix, double[] sorted) {
        System.out.println(prefix + "count|" + sorted.length);
        if (sorted.length > 0) {
            System.out.printf(Locale.ROOT, "%sp50_ms|%.3f%n%sp99_ms|%.3f%n%smax_ms|%.3f%n", prefix, percentile(sorted, 50), prefix, percentile(sorted, 99),
                    prefix, sorted[sorted.length - 1]);
        }
    }

    /** The smallest value that at least so many percent of all are not larger than. */
    static double percentile(double[] sorted, int percent) {
        return sorted[Math.max(0, (int) Math.ceil(sorted.length * percent / 100.0) - 1)];
    }
}
