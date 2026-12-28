package io.github.shikharsinha7.taskrelay.app;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.awaitility.Awaitility.await;

import io.github.shikharsinha7.taskrelay.JobClient;
import io.github.shikharsinha7.taskrelay.JobSpec;
import io.github.shikharsinha7.taskrelay.background.Reaper;
import io.github.shikharsinha7.taskrelay.support.InvariantChecks;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.worker.Worker;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.health.actuate.endpoint.HealthEndpoint;
import org.springframework.boot.health.actuate.endpoint.IndicatedHealthDescriptor;
import org.springframework.boot.health.contributor.Status;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

/** The two roles of the one application, each started on a database that is still empty. */
class QueueConfigurationTest {

    private final TestDatabase database = TestDatabase.createEmpty();
    private final JdbcClient jdbc = JdbcClient.create(database.dataSource());

    @Test
    void aWorkerRunsJobs() throws Exception {
        try (ConfigurableApplicationContext app = start("--taskrelay.worker.enabled=true")) {
            assertThat(app.getBeansOfType(Worker.class)).hasSize(1);
            assertThat(app.getBeansOfType(Reaper.class)).as("the worker has its own").isEmpty();

            long id = new JobClient(database.dataSource()).enqueue(JobSpec.of("effect").build()).jobId();

            await().untilAsserted(() -> assertThat(status(id)).isEqualTo("succeeded"));
            assertThat(jdbc.sql("SELECT job_id FROM effects").query(Long.class).list()).containsExactly(id);
        }
    }

    /** Its connections are counted, and HTTP requests must not take the ones that the heartbeats need. */
    @Test
    void aWorkerDoesNotAnswerTheApi() throws Exception {
        try (ConfigurableApplicationContext app = start("--taskrelay.worker.enabled=true", "--taskrelay.api.token=t");
                HttpClient http = HttpClient.newHttpClient()) {
            HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:"
                    + app.getEnvironment().getProperty("local.server.port") + "/v1/jobs")).header("Authorization", "Bearer t").build();

            assertThat(http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(404);
            assertThat(app.getBean("requestMappingHandlerMapping", RequestMappingHandlerMapping.class).getHandlerMethods().keySet())
                    .as("nor any other endpoint, whoever adds it").noneMatch(endpoint -> endpoint.toString().contains("/v1/"));
        }
    }

    @Test
    void aProcessWithoutAWorkerRunsNoJobsButTakesBackLostOnes() throws Exception {
        try (ConfigurableApplicationContext app = start("--taskrelay.reap-every=100ms")) {
            assertThat(app.getBeansOfType(Worker.class)).isEmpty();
            JobClient client = new JobClient(database.dataSource());
            long waiting = client.enqueue(JobSpec.of("effect").build()).jobId();
            long lost = client.enqueue(JobSpec.of("effect").build()).jobId();
            jdbc.sql("""
                    UPDATE jobs SET status = 'running', attempts = 1, lease_token = gen_random_uuid(), worker_id = 'gone',
                           lease_until = now() - interval '1 second' WHERE id = ?""").param(lost).update();

            await().untilAsserted(() -> assertThat(status(lost)).isEqualTo("queued"));

            assertThat(status(waiting)).isEqualTo("queued");
        }
    }

    /** There is no leader, so it doesn't matter which of them are still alive. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void everyProcessTurnsDueTimesIntoJobs(boolean worker) {
        try (ConfigurableApplicationContext app = start("--taskrelay.worker.enabled=" + worker)) {
            jdbc.sql("""
                    INSERT INTO schedules (name, cron_expr, timezone, queue, job_type, next_run_at)
                    VALUES ('often', '* * * * * *', 'Asia/Kolkata', 'default', 'effect', now())""").update();

            await().untilAsserted(() -> assertThat(jdbc.sql("""
                    SELECT count(*) FROM schedule_runs r JOIN jobs j ON j.id = r.job_id
                    WHERE r.outcome = 'ENQUEUED' AND j.type = 'effect' AND j.status = ?""").param(worker ? "succeeded" : "queued")
                    .query(Long.class).single()).isGreaterThanOrEqualTo(2));
        }
    }

    /** The first round begins at once. And whoever wants to keep everything can. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void everyProcessDeletesOldJobsUnlessThatIsSwitchedOff(boolean worker) {
        database.flyway().migrate();
        jdbc.sql("""
                INSERT INTO jobs (queue, type, status, finished_at, last_error) VALUES
                       ('default', 'effect', 'succeeded', now() - interval '8 days', NULL),
                       ('default', 'effect', 'succeeded', now() - interval '6 days', NULL),
                       ('default', 'effect', 'dead', now() - interval '1 year', 'x')""").update();
        try (ConfigurableApplicationContext _ = start("--taskrelay.worker.enabled=" + worker, "--taskrelay.retention.enabled=false")) {
            assertThat(jdbc.sql("SELECT count(*) FROM jobs").query(Long.class).single()).isEqualTo(3);
        }

        try (ConfigurableApplicationContext _ = start("--taskrelay.worker.enabled=" + worker)) {
            await().untilAsserted(() -> assertThat(jdbc.sql("SELECT status FROM jobs ORDER BY status").query(String.class).list())
                    .containsExactly("dead", "succeeded"));
        }
    }

    /**
     * With every slot lost the process answers and does nothing. Compose and Kubernetes ask /actuator/health, so that's where it has to show. That a
     * worker counts the slots it has lost is tested in the core.
     */
    @Test
    void aWorkerWithoutAWorkingSlotIsNotHealthy() {
        assertThat(WorkerHealth.of(5, 0).getStatus()).isEqualTo(Status.UP);
        assertThat(WorkerHealth.of(5, 4).getStatus()).isEqualTo(Status.UP);
        assertThat(WorkerHealth.of(5, 5).getStatus()).isEqualTo(Status.DOWN);

        try (ConfigurableApplicationContext worker = start("--taskrelay.worker.enabled=true")) {
            assertThat(((IndicatedHealthDescriptor) worker.getBean(HealthEndpoint.class).healthForPath("worker")).getDetails())
                    .containsExactlyInAnyOrderEntriesOf(Map.of("slots", 5, "stuck", 0));
        }
        try (ConfigurableApplicationContext api = start()) {
            assertThat(api.getBean(HealthEndpoint.class).healthForPath("worker")).isNull();
        }
    }

    /**
     * scripts/verify.sql is meant for a database that this app has worked on, with all of its handlers. Two of the jobs hang at first, one in Java
     * and one in SQL, and are ended by their limit.
     */
    @Test
    void afterOneJobOfEveryKindTheInvariantsHold() throws Exception {
        try (ConfigurableApplicationContext app = start("--taskrelay.worker.enabled=true")) {
            JobClient client = new JobClient(database.dataSource());
            for (String type : List.of("effect", "effect_plain", "effect_idempotent", "effect_slow", "effect_hangs")) {
                client.enqueue(JobSpec.of(type).build());
            }
            client.enqueue(JobSpec.of("effect_hangs").payload("{\"how\": \"sql\"}").build());
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(jdbc.sql("SELECT count(*) FROM jobs WHERE status = 'succeeded'")
                    .query(Long.class).single()).isEqualTo(6));
        }
        assertThat(jdbc.sql("SELECT error FROM job_attempts WHERE outcome = 'failed'").query(String.class).list())
                .hasSize(2).allMatch(error -> error.startsWith("it ran for longer than its limit of 5 s"));

        try (Connection connection = database.connect()) {
            assertThat(InvariantChecks.violations(connection)).isEmpty();
        }
    }

    /** The connection pool has to be open until the job has been given back. The demo job takes five seconds. */
    @Test
    void whenTheAppIsStoppedAnUnfinishedJobGoesBackToTheQueue() throws Exception {
        ConfigurableApplicationContext app = start("--taskrelay.worker.enabled=true", "--taskrelay.worker.shutdown-grace=100ms");
        long id = new JobClient(database.dataSource()).enqueue(JobSpec.of("effect_slow").build()).jobId();
        await().untilAsserted(() -> assertThat(status(id)).isEqualTo("running"));

        app.close();

        assertThat(status(id)).isEqualTo("queued");
        assertThat(jdbc.sql("SELECT attempts FROM jobs WHERE id = ?").param(id).query(Integer.class).single()).isZero();
        assertThat(jdbc.sql("SELECT count(*) FROM effects").query(Long.class).single()).isZero();
    }

    @Test
    void aWorkerWithTooFewConnectionsDoesNotStart() {
        assertThatExceptionOfType(Exception.class)
                .isThrownBy(() -> start("--taskrelay.worker.enabled=true", "--taskrelay.worker.slots=6"))
                .havingRootCause()
                .withMessageContaining("needs a pool of 12 connections")
                .withMessageContaining("is 11");
    }

    private String status(long id) {
        return jdbc.sql("SELECT status FROM jobs WHERE id = ?").param(id).query(String.class).single();
    }

    private ConfigurableApplicationContext start(String... settings) {
        List<String> arguments = new ArrayList<>(List.of(settings));
        arguments.addAll(List.of("--server.port=0", "--spring.datasource.url=" + database.url(),
                "--spring.datasource.username=" + database.username(), "--spring.datasource.password=" + database.password()));
        return new SpringApplicationBuilder(TaskRelayApplication.class).run(arguments.toArray(String[]::new));
    }
}
