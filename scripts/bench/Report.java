import java.io.IOException;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Makes results.csv and results.md from the files that scripts/bench.sh has written, one for each run.
 *
 * <pre>
 * java Report line &lt;run.csv&gt;     one run in one line, for whoever is watching
 * java Report all &lt;folder&gt;       everything. Exit code 1 if any run has lost a job, had an effect twice, or broke an invariant
 * </pre>
 *
 * A cell is the median of the runs, with the lowest and the highest behind it. What must be zero is added up over the runs instead, so that a median
 * can't hide it. A row without all of its runs says how many it has, and one without any isn't there.
 */
class Report {

    /** One run: its numbers by name, and those that were taken over time, by name and second. */
    private record Run(String name, int round, Map<String, Double> numbers, Map<String, TreeMap<Integer, Double>> series) {

        double get(String number) {
            return numbers.getOrDefault(number, Double.NaN);
        }

        double wrong() {
            return get("lost") + get("duplicate_effects") + get("violations");
        }

        /** Nothing is wrong with these, the queue is there for them. But no handler of the benchmark fails on purpose, so somebody should look. */
        double failedAttempts() {
            return numbers.getOrDefault("failed_attempts", 0.0);
        }
    }

    private final Map<String, List<Run>> runs = new TreeMap<>();
    private final PrintStream out;

    private Report(PrintStream out) {
        this.out = out;
    }

    public static void main(String[] args) throws IOException {
        if (args[0].equals("line")) {
            System.out.println(line(read(Path.of(args[1]))));
            return;
        }
        Path folder = Path.of(args[1]);
        List<Run> all = new ArrayList<>();
        try (Stream<Path> files = Files.list(folder.resolve("runs"))) {
            files.filter(file -> file.toString().endsWith(".csv")).sorted().forEach(file -> all.add(read(file)));
        }
        writeCsv(folder.resolve("results.csv"), all);
        try (PrintStream file = new PrintStream(folder.resolve("results.md").toFile(), StandardCharsets.UTF_8)) {
            Report report = new Report(file);
            all.forEach(run -> report.runs.computeIfAbsent(run.name(), _ -> new ArrayList<>()).add(run));
            report.write(Files.readString(folder.resolve("environment.txt")));
        }
        if (all.stream().anyMatch(run -> !(run.wrong() == 0))) { // written this way, NaN is wrong too: a run without an answer isn't right
            System.exit(1);
        }
    }

    // ---- reading

    private static Run read(Path file) {
        String[] name = file.getFileName().toString().split("\\."); // work0-4x5.2.csv
        Map<String, Double> numbers = new TreeMap<>();
        Map<String, TreeMap<Integer, Double>> series = new TreeMap<>();
        for (String line : lines(file)) {
            String[] parts = line.split("\\|");
            numbers.put(parts[0], Double.valueOf(parts[1]));
        }
        Path steps = file.resolveSibling(name[0] + "." + name[1] + ".series");
        for (String line : Files.exists(steps) ? lines(steps) : List.<String>of()) {
            String[] parts = line.split("\\|");
            series.computeIfAbsent(parts[1], _ -> new TreeMap<>()).put(Integer.valueOf(parts[0]), Double.valueOf(parts[2]));
        }
        return new Run(name[0], Integer.parseInt(name[1]), numbers, series);
    }

    private static List<String> lines(Path file) {
        try {
            return Files.readAllLines(file).stream().filter(line -> !line.isBlank()).toList();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void writeCsv(Path file, List<Run> all) throws IOException {
        List<String> lines = new ArrayList<>(List.of("run,round,second,number,value"));
        for (Run run : all) {
            run.numbers().forEach((number, value) -> lines.add("%s,%d,,%s,%s".formatted(run.name(), run.round(), number, plain(value))));
            run.series().forEach((number, steps) -> steps.forEach((second, value) ->
                    lines.add("%s,%d,%d,%s,%s".formatted(run.name(), run.round(), second, number, plain(value)))));
        }
        Files.write(file, lines);
    }

    private static String line(Run run) {
        String speed = run.numbers().containsKey("jobs_per_s") ? "%.0f jobs/s, ".formatted(run.get("jobs_per_s")) : "";
        String failed = run.failedAttempts() > 0 ? ", %.0f failed attempts".formatted(run.failedAttempts()) : "";
        return speed + "%.0f lost, %.0f twice, %.0f violations%s%s".formatted(run.get("lost"), run.get("duplicate_effects"), run.get("violations"), failed,
                run.wrong() == 0 ? "" : "   <-- WRONG");
    }

    // ---- writing

    private void write(String environment) {
        out.println("# Benchmark\n\nFrom `scripts/bench.sh`. A cell is the median of the runs, with the lowest and the highest in brackets. Lost jobs, effects that");
        out.println("happened twice and violations of `scripts/verify.sql` are the sums of all runs.\n");
        out.println("```\n" + environment.strip() + "\n```");
        scaling();
        claimStyle();
        depth();
        steady();
        keys();
        heartbeats();
        recovery();
        firstMinutes();
        bloat();
        whereTheTimeGoes();
        out.printf("%nIn all: %d runs, %,.0f jobs, %.0f lost, %.0f effects twice, %.0f violations.%n", all().size(), sum(all(), "jobs_checked"),
                sum(all(), "lost"), sum(all(), "duplicate_effects"), sum(all(), "violations"));
        String failed = all().stream().filter(run -> run.failedAttempts() > 0).map(run -> "%s, round %d: %.0f".formatted(run.name(), run.round(), run.failedAttempts()))
                .collect(Collectors.joining("; "));
        if (!failed.isEmpty()) {
            out.println("Attempts that failed, so that their jobs were tried again or wait for that (`runs/*.failures` say why): " + failed + ".");
        }
    }

    private void scaling() {
        if (nothingOf("work0-1x5", "work0-2x5", "work0-4x5", "work20-1x5", "work20-4x5", "work20-8x5", "work200-4x5")) {
            return;
        }
        title("More workers", "Each job inserts one row, then sleeps for so long in the same transaction, and commits. At 0 ms it still inserts and commits. A process has one"
                + " thread that claims. CPUs: how many were busy on average; PostgreSQL may use 2. WAL fsync: how much of the time PostgreSQL was waiting for the disk to confirm"
                + " a write of its log. There is one log, so near 100 % only more jobs per write"
                + " help.");
        table("Sleep", "Processes x threads", "Could do at most", "Jobs/s", "PostgreSQL CPUs", "Workers' CPUs", "The machine's CPUs", "WAL fsync busy", "Claim p50 ms", "Claim p99 ms");
        for (String name : List.of("work0-1x5", "work0-2x5", "work0-4x5", "work20-1x5", "work20-4x5", "work20-8x5", "work200-4x5")) {
            int sleep = Integer.parseInt(name.substring(4, name.indexOf('-')));
            int threads = Arrays.stream(name.substring(name.indexOf('-') + 1).split("x")).mapToInt(Integer::parseInt).reduce(1, (a, b) -> a * b);
            row(name, sleep + " ms", size(name), sleep == 0 ? "" : "%,d/s".formatted(threads * 1000 / sleep), cell(name, "jobs_per_s", 0),
                    cell(name, "cpu_postgres", 2), cell(name, "cpu_worker", 2), cell(name, "cpu_machine", 2),
                    cell(name, run -> run.get("wal_sync_ms") / run.get("seconds") / 10, 0) + " %", cell(name, "claimBatch:p50_ms", 2),
                    cell(name, "claimBatch:p99_ms", 2));
        }
    }

    private void claimStyle() {
        if (nothingOf("waiting-4x5", "skipping-16x1", "waiting-16x1")) {
            return;
        }
        title("`SKIP LOCKED` or waiting", "The same jobs at 0 ms. The second image differs from the first one in one line: its claim waits for locked rows (`for-update.diff`)."
                + " As many claimers as processes.");
        table("Claimers", "Processes x threads", "Claim", "Jobs/s", "Claim p50 ms", "Claim p99 ms", "PostgreSQL CPUs", "Sessions that wait for a row");
        for (String[] pair : new String[][] {{"work0-4x5", "SKIP LOCKED"}, {"waiting-4x5", "waits"}, {"skipping-16x1", "SKIP LOCKED"}, {"waiting-16x1", "waits"}}) {
            String name = pair[0];
            row(name, size(name).substring(0, size(name).indexOf(' ')), size(name), pair[1], cell(name, "jobs_per_s", 0), cell(name, "claimBatch:p50_ms", 2),
                    cell(name, "claimBatch:p99_ms", 2), cell(name, "cpu_postgres", 2), cells(name, 2, "wait:Lock:transactionid", "wait:Lock:tuple"));
        }
    }

    private void depth() {
        if (nothingOf("depth-10000", "depth-1000000")) {
            return;
        }
        title("How many jobs wait", "4 x 5 at 0 ms, and as many new jobs come as are done. The API's process counts the waiting jobs every 5 s, for the metrics.");
        table("Waiting", "Jobs/s", "Claim p50 ms", "Claim p99 ms", "Pages per claim", "PostgreSQL CPUs", "One look for the metrics, ms");
        for (String name : List.of("depth-10000", "depth-1000000")) {
            row(name, cell(name, "waiting", 0), cell(name, "jobs_per_s", 0), cell(name, "claimBatch:p50_ms", 2), cell(name, "claimBatch:p99_ms", 2),
                    cell(name, "db:claim_batch:pages", 0), cell(name, "cpu_postgres", 2), cell(name, "db:metrics_queues:ms", 0));
        }
    }

    private void steady() {
        if (nothingOf("steady-100", "steady-500")) {
            return;
        }
        title("From the enqueue to the end", "4 x 5 at 0 ms. Jobs arrive one by one at random moments, fewer than the workers could do, so nothing piles up.");
        table("Arrive", "Until it's claimed, p50 ms", "p99 ms", "Until it's done, p50 ms", "p99 ms", "Claim p99 ms", "PostgreSQL CPUs");
        for (String name : List.of("steady-100", "steady-500")) {
            row(name, cell(name, "arrived_per_s", 0) + "/s", cell(name, "pickup_p50_ms", 0), cell(name, "pickup_p99_ms", 0), cell(name, "end_to_end_p50_ms", 0),
                    cell(name, "end_to_end_p99_ms", 0), cell(name, "claimBatch:p99_ms", 2), cell(name, "cpu_postgres", 2));
        }
    }

    private void keys() {
        if (nothingOf("key-one", "key-thousand")) {
            return;
        }
        title("One hot key", "4 x 5 at 0 ms, 100,000 jobs that share so many serialization keys. Jobs of one key run one after the other.");
        table("Keys", "Jobs/s", "Claim of a keyed job, p50 ms", "p99 ms", "PostgreSQL CPUs");
        for (String name : List.of("key-one", "key-thousand")) {
            row(name, name.equals("key-one") ? "1" : "1,000", cell(name, "jobs_per_s", 0), cell(name, "claimKeyed:p50_ms", 2), cell(name, "claimKeyed:p99_ms", 2),
                    cell(name, "cpu_postgres", 2));
        }
    }

    private void heartbeats() {
        if (nothingOf("heartbeats")) {
            return;
        }
        title("Heartbeats", "100 jobs that run for the whole time. First with a lease of 600 s, so that no heartbeat is due, then with one of 3 s, so that each job sends one a"
                + " second.");
        table("Heartbeats/s", "Heartbeat p50 ms", "p99 ms", "PostgreSQL CPUs without", "with", "CPU ms per heartbeat", "WAL bytes per heartbeat");
        String name = "heartbeats";
        row(name, cell(name, run -> run.get("lease3_heartbeat:count") / run.get("lease3_seconds"), 0), cell(name, "lease3_heartbeat:p50_ms", 2),
                cell(name, "lease3_heartbeat:p99_ms", 2), cell(name, "lease600_cpu_postgres", 3), cell(name, "lease3_cpu_postgres", 3),
                cell(name, run -> 1000 * (run.get("lease3_cpu_postgres") * run.get("lease3_seconds") - run.get("lease600_cpu_postgres") * run.get("lease600_seconds"))
                        / run.get("lease3_heartbeat:count"), 2),
                cell(name, run -> (run.get("lease3_wal_bytes") - run.get("lease600_wal_bytes")) / run.get("lease3_heartbeat:count"), 0));
    }

    private void recovery() {
        if (nothingOf("recovery")) {
            return;
        }
        title("A worker is killed", "4 x 5, eight jobs of one second arrive per second. One worker gets `SIGKILL`. How long until the jobs it had are done after all, in seconds"
                + " from the kill? The four waits follow one another, and each number is that of the job that waited longest there.");
        table("Lease", "Jobs hit", "Lease ends", "Reaper", "Backoff", "Next claim", "All done after");
        for (String lease : List.of("lease30", "lease10")) {
            String name = "recovery";
            row(name, lease.substring(5) + " s", cell(name, lease + "_jobs_hit", 0), cell(name, lease + "_wait_lease_s", 1), cell(name, lease + "_wait_reaper_s", 1),
                    cell(name, lease + "_wait_backoff_s", 1), cell(name, lease + "_wait_claim_s", 1), cell(name, lease + "_all_done_s", 1));
        }
    }

    private void firstMinutes() {
        if (nothingOf("first-minutes")) {
            return;
        }
        title("The first minutes", "A table that was analyzed when it had 60 jobs, then many at once, and nobody runs `ANALYZE` by hand. 4 x 5 at 0 ms. The seconds count from"
                + " the moment they are there.");
        overTime(List.of("first-minutes"), Map.of("first-minutes", ""), "jobs_per_s", "Jobs/s", 0);
        overTime(List.of("first-minutes"), Map.of("first-minutes", ""), "vacuums", "Autovacuum has come since the beginning, times", 0);
    }

    private void bloat() {
        if (nothingOf("bloat-nobody", "bloat-held", "bloat-limit")) {
            return;
        }
        title("A transaction that stays open", "4 x 5 at 0 ms. It's opened at 0 s, reads one row and does nothing else. \"Limit\": PostgreSQL ends it after 60 s, as"
                + " docker-compose.yml says. \"Held\": the session has switched that off for itself. \"Nobody\": there is none.");
        List<String> names = List.of("bloat-nobody", "bloat-held", "bloat-limit");
        table("Transaction", "Jobs in all", "Jobs/s", "Claim p99 ms", "PostgreSQL CPUs");
        for (String name : names) {
            row(name, heading(name), cell(name, "jobs", 0), cell(name, "jobs_per_s", 0), cell(name, "claimBatch:p99_ms", 2), cell(name, "cpu_postgres", 2));
        }
        Map<String, String> headings = names.stream().collect(Collectors.toMap(name -> name, Report::heading));
        overTime(names, headings, "jobs_per_s", "Jobs/s", 0);
        overTime(names, headings, "claim_p50_ms", "Claim p50, ms", 1);
        overTime(names, headings, "claim_p99_ms", "Claim p99, ms", 1);
        overTime(names, headings, "dead_rows", "Dead rows in `jobs`, as PostgreSQL estimates them", 0);
        overTime(names, headings, "vacuums", "Autovacuum has come since the beginning, times", 0);
        overTime(names, headings, "table_mb", "The table, MB", 0);
    }

    private static String heading(String name) {
        return switch (name) {
            case "bloat-nobody" -> "nobody";
            case "bloat-held" -> "held";
            default -> "limit";
        };
    }

    /** A line for each run's median at each step. */
    private void overTime(List<String> names, Map<String, String> headings, String number, String title, int digits) {
        List<String> there = names.stream().filter(runs::containsKey).toList();
        Set<Integer> seconds = new TreeSet<>();
        there.forEach(name -> runs.get(name).forEach(run -> seconds.addAll(run.series().getOrDefault(number, new TreeMap<>()).keySet())));
        if (seconds.isEmpty()) {
            return;
        }
        out.println("\n" + title + ", from this second on:\n");
        header(Stream.concat(Stream.of(""), seconds.stream().map(second -> second + " s")).toList());
        for (String name : there) {
            List<String> cells = new ArrayList<>(List.of(headings.get(name)));
            for (int second : seconds) {
                cells.add(cell(runs.get(name).stream().mapToDouble(run -> run.series().getOrDefault(number, new TreeMap<>()).getOrDefault(second, Double.NaN))
                        .toArray(), digits));
            }
            out.println(joined(cells));
        }
    }

    private void whereTheTimeGoes() {
        String name = "work0-4x5";
        if (nothingOf(name)) {
            return;
        }
        List<Run> these = runs.get(name);
        title("Where the time goes", "At 4 x 5 and 0 ms. What PostgreSQL's sessions were doing, as an average number of them, and which statements took how long."
                + " \"running\" is a session that waits for nothing but a CPU.");
        header(List.of("Doing", "Sessions"));
        names(these, "wait:").stream().filter(wait -> median(these, wait) >= 0.05).sorted((a, b) -> Double.compare(median(these, b), median(these, a)))
                .forEach(wait -> out.println(joined(List.of(wait.substring(5), cell(name, wait, 2)))));
        out.println();
        header(List.of("Statement", "Per job", "ms each", "ms per job", "Pages each"));
        names(these, "db:").stream().filter(statement -> statement.endsWith(":total_ms")).map(statement -> statement.substring(0, statement.length() - 9))
                .sorted((a, b) -> Double.compare(median(these, b + ":total_ms"), median(these, a + ":total_ms"))).limit(6)
                .forEach(statement -> out.println(joined(List.of("`" + statement.substring(3) + "`",
                        cell(name, run -> run.get(statement + ":calls") / run.get("jobs"), 2), cell(name, statement + ":ms", 3),
                        cell(name, run -> run.get(statement + ":total_ms") / run.get("jobs"), 3), cell(name, statement + ":pages", 0)))));
        out.printf("%nPer job: %s ms of CPU time in PostgreSQL, %s ms in the workers, %s bytes of WAL. One fsync of the WAL took %s ms and served %s jobs.%n",
                cell(name, run -> 1000 * run.get("cpu_postgres") / run.get("jobs_per_s"), 2), cell(name, run -> 1000 * run.get("cpu_worker") / run.get("jobs_per_s"), 2),
                cell(name, run -> run.get("wal_bytes") / run.get("jobs"), 0), cell(name, run -> run.get("wal_sync_ms") / run.get("wal_syncs"), 2),
                cell(name, run -> run.get("jobs") / run.get("wal_syncs"), 1));
    }

    // ---- tables

    private void title(String title, String explained) {
        out.println("\n## " + title + "\n\n" + explained + "\n");
    }

    private boolean nothingOf(String... names) {
        return Arrays.stream(names).noneMatch(runs::containsKey);
    }

    /** With the four columns that every row ends with. */
    private void table(String... columns) {
        header(Stream.concat(Arrays.stream(columns), Stream.of("Lost", "Twice", "Violations", "Runs")).toList());
    }

    private void header(List<String> columns) {
        out.println(joined(columns));
        out.println("|" + "---|".repeat(columns.size()));
    }

    private void row(String name, String... cells) {
        List<Run> these = runs.get(name);
        if (these != null) {
            out.println(joined(Stream.concat(Arrays.stream(cells), Stream.of("%.0f".formatted(sum(these, "lost")), "%.0f".formatted(sum(these, "duplicate_effects")),
                    "%.0f".formatted(sum(these, "violations")), Integer.toString(these.size()))).toList()));
        }
    }

    private static String joined(List<String> cells) {
        return "| " + String.join(" | ", cells) + " |";
    }

    /** "work0-4x5" is "4 x 5". */
    private static String size(String name) {
        return name.substring(name.indexOf('-') + 1).replace("x", " x ");
    }

    // ---- numbers

    private interface Number {
        double of(Run run);
    }

    private String cell(String name, String number, int digits) {
        return cell(name, run -> run.get(number), digits);
    }

    /** Several numbers added up, of which some may not be there. */
    private String cells(String name, int digits, String... numbers) {
        return cell(name, run -> Arrays.stream(numbers).mapToDouble(number -> run.numbers().getOrDefault(number, 0.0)).sum(), digits);
    }

    private String cell(String name, Number number, int digits) {
        return runs.containsKey(name) ? cell(runs.get(name).stream().mapToDouble(number::of).toArray(), digits) : "";
    }

    private static String cell(double[] values, int digits) {
        double[] sorted = Arrays.stream(values).filter(value -> !Double.isNaN(value) && !Double.isInfinite(value)).sorted().toArray();
        if (sorted.length == 0) {
            return "-";
        }
        String median = number(median(sorted), digits);
        String lowest = number(sorted[0], digits);
        String highest = number(sorted[sorted.length - 1], digits);
        return lowest.equals(highest) ? median : median + " (" + lowest + "-" + highest + ")";
    }

    private static double median(double[] sorted) {
        int middle = sorted.length / 2;
        return sorted.length % 2 == 1 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2;
    }

    private static double median(List<Run> these, String number) {
        double[] sorted = these.stream().mapToDouble(run -> run.numbers().getOrDefault(number, 0.0)).sorted().toArray();
        return median(sorted);
    }

    private static double sum(Collection<Run> these, String number) {
        return these.stream().mapToDouble(run -> run.get(number)).sum();
    }

    private List<Run> all() {
        return runs.values().stream().flatMap(Collection::stream).toList();
    }

    private static Set<String> names(List<Run> these, String prefix) {
        return these.stream().flatMap(run -> run.numbers().keySet().stream()).filter(name -> name.startsWith(prefix)).collect(Collectors.toCollection(TreeSet::new));
    }

    private static String number(double value, int digits) {
        return String.format(Locale.ROOT, "%,." + digits + "f", value);
    }

    private static String plain(double value) {
        return value == Math.rint(value) && Math.abs(value) < 1e15 ? Long.toString((long) value) : Double.toString(value);
    }
}
