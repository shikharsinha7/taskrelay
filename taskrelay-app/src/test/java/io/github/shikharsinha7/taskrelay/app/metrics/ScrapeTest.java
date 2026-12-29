package io.github.shikharsinha7.taskrelay.app.metrics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.zaxxer.hikari.HikariDataSource;
import io.github.shikharsinha7.taskrelay.JobClient;
import io.github.shikharsinha7.taskrelay.JobSpec;
import io.github.shikharsinha7.taskrelay.app.TaskRelayApplication;
import io.github.shikharsinha7.taskrelay.schedule.ScheduleAdmin;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.regex.MatchResult;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * What Prometheus gets to read, from a worker and from the API's process, after jobs that ended in every way there is without a kill. The jobs run once,
 * and all tests look at what they have left behind.
 */
@Timeout(120)
class ScrapeTest {

    private static final Pattern METRIC = Pattern.compile("\\b(?:taskrelay|hikaricp)_[a-z_]+[a-z]\\b");
    private static final String KEY = "customer-4711-secret";

    private static final TestDatabase DATABASE = TestDatabase.createEmpty();
    private static final JdbcClient JDBC = JdbcClient.create(DATABASE.dataSource());

    private static ConfigurableApplicationContext api;
    private static ConfigurableApplicationContext worker;

    @BeforeAll
    static void letJobsEndInEveryWay() throws Exception {
        api = start("--taskrelay.api.token=" + KEY, "--taskrelay.metrics.every=200ms");
        worker = start("--taskrelay.worker.enabled=true");
        JobClient client = new JobClient(DATABASE.dataSource());
        for (int i = 0; i < 7; i++) {
            client.enqueue(JobSpec.of("effect").payload("{\"card\": \"" + KEY + "\"}").enqueueKey(KEY + i).dedupeKey(KEY + i).serializationKey(KEY).build());
        }
        client.enqueue(JobSpec.of("effect_plain").build());
        for (int i = 0; i < 2; i++) {
            client.enqueue(JobSpec.of("effect").payload("{\"work_ms\": -1}").maxAttempts(1).build()); // no thread can sleep for -1 ms, so it fails
        }
        client.enqueue(JobSpec.of("effect_hangs").maxAttempts(2).build()); // over its limit at first, and then it succeeds
        client.enqueue(JobSpec.of("made-up-" + KEY).build()); // given back
        JDBC.sql("INSERT INTO schedules (name, cron_expr, queue, job_type, next_run_at) VALUES (?, '0 0 0 1 1 *', 'default', 'effect',"
                + " date_trunc('year', now()))").param(KEY).update();
        api.getBean(ScheduleAdmin.class).trigger(JDBC.sql("SELECT id FROM schedules").query(Long.class).single());
        await().atMost(Duration.ofSeconds(40)).untilAsserted(() -> {
            assertThat(JDBC.sql("SELECT count(*) FROM jobs WHERE finished_at IS NOT NULL").query(Integer.class).single()).isEqualTo(13);
            assertThat(JDBC.sql("SELECT count(*) FROM job_attempts WHERE finished_at IS NULL").query(Integer.class).single()).isZero();
        });
        // Otherwise it would be claimed and given back every half a minute, and perhaps between two of the numbers that are compared.
        JDBC.sql("UPDATE jobs SET run_at = now() + interval '1 day' WHERE status = 'queued'").update();
        // Counted right after the commit, and the database's own numbers at the next look.
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(sum("taskrelay_attempts_total", "outcome=\"succeeded\"")).isEqualTo(11);
            assertThat(sum("taskrelay_attempts_total", "outcome=\"released\"")).isPositive();
            assertThat(sum("taskrelay_queue_depth", "status=\"dead\"")).isEqualTo(2);
            assertThat(sum("taskrelay_queue_depth", "status=\"queued\"")).isEqualTo(1);
        });
    }

    @AfterAll
    static void stop() {
        worker.close();
        api.close();
    }

    /** Nobody was killed, and every answer has arrived. So whoever adds up the processes comes to what the database says. */
    @Test
    void theCountersAgreeWithTheDatabase() {
        Map<String, Double> counted = new TreeMap<>();
        for (String outcome : List.of("succeeded", "failed")) {
            counted.put(outcome, sum("taskrelay_attempts_total", "outcome=\"" + outcome + "\""));
        }
        counted.put("dead", sum("taskrelay_dead_total", ""));
        counted.put("claimed and not given back", sum("taskrelay_jobs_claimed_total", "") - sum("taskrelay_attempts_total", "outcome=\"released\""));
        counted.put("runs of schedules", sum("taskrelay_schedule_runs_total", "outcome=\"enqueued\""));
        counted.put("over the limit", sum("taskrelay_over_limit_total", ""));
        counted.put("lost leases", sum("taskrelay_leases_expired_total", ""));
        counted.put("fenced", sum("taskrelay_fenced_total", ""));

        assertThat(counted).isEqualTo(Map.of("succeeded", inDatabase("job_attempts WHERE outcome = 'succeeded'"),
                "failed", inDatabase("job_attempts WHERE outcome = 'failed'"),
                "dead", inDatabase("jobs WHERE status = 'dead'"),
                "claimed and not given back", inDatabase("job_attempts"),
                "runs of schedules", inDatabase("schedule_runs WHERE outcome = 'ENQUEUED'"),
                "over the limit", inDatabase("job_attempts WHERE error LIKE '%longer than its limit%'"),
                "lost leases", inDatabase("job_attempts WHERE outcome IN ('lease_expired', 'fenced')"),
                "fenced", 0.0));
        assertThat(counted).containsEntry("succeeded", 11.0).containsEntry("failed", 3.0).containsEntry("dead", 2.0).containsEntry("runs of schedules", 2.0);
        assertThat(sum("taskrelay_unknown_type_total", "")).as("the job of nobody's type").isEqualTo(sum("taskrelay_attempts_total", "outcome=\"released\""))
                .isPositive();
    }

    /** Whatever the dashboard or the docs talk about has to be there, or somebody will look for it at three in the morning. And the other way round. */
    @Test
    void everyMetricThatIsNamedSomewhereIsThereAndEveryOneHasItsLineInTheDocs() throws IOException {
        Set<String> scraped = samples().map(line -> line.split("[{ ]")[0]).collect(Collectors.toSet());
        Set<String> named = new TreeSet<>();
        for (Path file : List.of(Path.of("../README.md"), Path.of("../docs"), Path.of("../ops"))) {
            try (Stream<Path> files = Files.walk(file)) {
                for (Path each : files.filter(Files::isRegularFile).toList()) {
                    METRIC.matcher(Files.readString(each)).results().map(MatchResult::group).forEach(named::add);
                }
            }
        }
        assertThat(named).as("in the docs and on the dashboard").hasSizeGreaterThan(20).allSatisfy(name ->
                assertThat(scraped).as(name).anyMatch(sample -> sample.equals(name) || (sample.startsWith(name) && sample.substring(name.length()).matches("_(bucket|count|sum|max)"))));

        String docs = Files.readString(Path.of("../docs/metrics.md"));
        assertThat(scraped.stream().filter(name -> name.startsWith("taskrelay_")).map(name -> name.replaceFirst("_(bucket|count|sum|max)$", "")).distinct())
                .allSatisfy(name -> assertThat(docs).contains("`" + name));
    }

    /**
     * Every process says the same about the database, so its numbers must not be added up. A counter must be, but it says nothing before it's a rate, and the
     * rate comes first: a worker that begins anew at zero would look like a fall of the sum.
     */
    @Test
    void theDashboardAddsUpOnlyWhatEachProcessCountsForItself() throws IOException {
        Set<String> aboutTheDatabase = all().lines().filter(line -> line.startsWith("# HELP") && line.endsWith("use max, not sum"))
                .map(line -> line.split(" ")[2]).collect(Collectors.toSet());
        List<String> queries = Pattern.compile("\"expr\": \"((?:[^\"\\\\]|\\\\.)*)\"").matcher(Files.readString(Path.of("../ops/grafana/dashboards/taskrelay.json")))
                .results().map(found -> found.group(1)).toList();

        assertThat(aboutTheDatabase).hasSize(11);
        assertThat(queries).hasSizeGreaterThan(30).allSatisfy(query -> assertThat(METRIC.matcher(query).results()).allSatisfy(metric -> {
            String before = query.substring(0, metric.start());
            if (aboutTheDatabase.contains(metric.group())) {
                assertThat(before).as(query).matches(".*max(?: by \\([a-z, ]+\\) )?\\($");
            } else if (metric.group().matches(".*_(total|bucket)")) {
                assertThat(before).as(query).matches(".*sum(?: by \\([a-z, ]+\\) )?\\((rate|increase)\\($");
            } else {
                assertThat(before).as(query).endsWith("sum(");
            }
        }));
    }

    /** Anybody who can reach the port can read this. So it must not say anything about a single job. */
    @Test
    void nothingInItComesFromAJob() {
        assertThat(all()).doesNotContain(KEY).doesNotContain("limit of 5 s").doesNotContain("work_ms");
        String workerId = JDBC.sql("SELECT id FROM workers").query(String.class).single();
        assertThat(all()).doesNotContain(workerId.substring(workerId.lastIndexOf(':') + 1));
        assertThat(samples().filter(line -> line.startsWith("taskrelay_")).flatMap(line -> Pattern.compile("type=\"([^\"]*)\"").matcher(line).results())
                .map(found -> found.group(1)).collect(Collectors.toSet()))
                .containsExactlyInAnyOrder("effect", "effect_hangs", "effect_idempotent", "effect_plain", "effect_slow", "poison", "other");
    }

    /** With one per worker, everybody who adds them up would get a number that is too high. */
    @Test
    void theNumbersOfTheDatabaseAreReportedOnceAndNotByTheWorkers() {
        Predicate<String> aboutTheDatabase = line -> line.matches("taskrelay_(queue_|oldest_|expired_running|workers_|schedules_|table_|purge_kept).*");

        assertThat(scrape(worker).lines().filter(aboutTheDatabase)).isEmpty();
        assertThat(scrape(api).lines().filter(aboutTheDatabase)).anyMatch(line -> line.equals("taskrelay_queue_depth{queue=\"default\",status=\"dead\"} 2.0"))
                .anyMatch(line -> line.equals("taskrelay_queue_depth{queue=\"default\",status=\"queued\"} 1.0"))
                .anyMatch(line -> line.equals("taskrelay_workers_alive 1.0"));
        assertThat(scrape(api)).as("it runs no jobs").doesNotContain("taskrelay_slots").doesNotContain("taskrelay_jobs_claimed").contains("taskrelay_dead_total");
        assertThat(scrape(worker)).contains("taskrelay_slots 5.0", "taskrelay_slots_busy 0.0", "taskrelay_slots_stuck 0.0");
    }

    /** Prometheus asks every few seconds, whatever state the worker is in. The heartbeats need these connections. */
    @Test
    void aScrapeTakesNoConnection() throws Exception {
        for (ConfigurableApplicationContext app : List.of(worker, api)) {
            HikariDataSource pool = app.getBean(HikariDataSource.class);
            List<Connection> all = new ArrayList<>();
            try {
                for (int i = 0; i < pool.getMaximumPoolSize(); i++) {
                    all.add(pool.getConnection());
                }
                long start = System.nanoTime();

                assertThat(scrape(app)).contains("taskrelay_");

                assertThat(Duration.ofNanos(System.nanoTime() - start)).as("a connection would take two seconds not to come").isLessThan(Duration.ofSeconds(1));
            } finally {
                for (Connection connection : all) {
                    connection.close();
                }
            }
        }
    }

    // ---- helpers

    private static ConfigurableApplicationContext start(String... settings) {
        List<String> all = new ArrayList<>(List.of("--server.port=0", "--spring.datasource.url=" + DATABASE.url(),
                "--spring.datasource.username=" + DATABASE.username(), "--spring.datasource.password=" + DATABASE.password()));
        all.addAll(List.of(settings));
        return new SpringApplicationBuilder(TaskRelayApplication.class).run(all.toArray(String[]::new));
    }

    private static String scrape(ConfigurableApplicationContext app) {
        URI uri = URI.create("http://localhost:" + app.getEnvironment().getProperty("local.server.port") + "/actuator/prometheus");
        try (HttpClient http = HttpClient.newHttpClient()) {
            HttpResponse<String> response = http.send(HttpRequest.newBuilder(uri).build(), HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).isEqualTo(200);
            return response.body();
        } catch (IOException | InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String all() {
        return scrape(worker) + scrape(api);
    }

    private static Stream<String> samples() {
        return all().lines().filter(line -> !line.startsWith("#"));
    }

    /** Over both processes, all labels that aren't mentioned. */
    private static double sum(String name, String label) {
        return samples().filter(line -> line.startsWith(name) && line.contains(label)).mapToDouble(line -> Double.parseDouble(line.substring(line.lastIndexOf(' ')))).sum();
    }

    private static double inDatabase(String where) {
        return JDBC.sql("SELECT count(*) FROM " + where).query(Double.class).single();
    }
}
