package io.github.shikharsinha7.taskrelay.app.api;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.app.TestDatabaseConfiguration;
import io.github.shikharsinha7.taskrelay.app.api.ApiClient.Answer;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.stream.StreamSupport;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;

/** What each endpoint does when all is well. No worker runs here, so jobs stay as they are put. The errors are in ApiErrorsTest. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "taskrelay.api.token=" + ApiClient.TOKEN)
@Import(TestDatabaseConfiguration.class)
class JobApiTest {

    @LocalServerPort
    int port;

    @Autowired
    JdbcClient jdbc;

    private ApiClient api;
    private String queue;

    @BeforeEach
    void aQueueOfItsOwn() {
        api = new ApiClient(port);
        queue = "q-" + UUID.randomUUID();
        jdbc.sql("INSERT INTO queues (name, max_attempts) VALUES (?, 7)").param(queue).update();
    }

    @Test
    void aJobNeedsOnlyAType() throws Exception {
        Answer answer = api.post("/v1/jobs", "{\"type\": \"effect\"}");

        assertThat(answer.status()).isEqualTo(201);
        assertThat(answer.contentType()).contains("application/json");
        long id = answer.get("id").asLong();
        assertThat(answer.location()).contains("/v1/jobs/" + id);
        assertThat(answer.string("queue") + " " + answer.string("type") + " " + answer.string("status")).isEqualTo("default effect queued");
        assertThat(answer.get("max_attempts").asInt()).isEqualTo(20);
        assertThat(answer.get("deduplicated").asBoolean()).isFalse();
        assertThat(Instant.parse(answer.string("run_at"))).isBefore(Instant.now().plusSeconds(5));
        assertThat(jdbc.sql("SELECT payload::text FROM jobs WHERE id = ?").param(id).query(String.class).single()).isEqualTo("{}");
    }

    @Test
    void everythingElseCanBeSaidToo() throws Exception {
        Answer answer = api.post("/v1/jobs", """
                {"type": "effect", "queue": "%s", "payload": {"n": 42}, "priority": -10, "run_at": "2027-01-12T14:30:00+05:30",
                 "max_attempts": 3, "dedupe_key": "d", "serialization_key": "s"}""".formatted(queue), "e");

        assertThat(answer.status()).isEqualTo(201);
        Answer job = api.get(answer.location().orElseThrow());
        assertThat(job.status()).isEqualTo(200);
        assertThat(job.text()).startsWith("{\"id\":" + answer.get("id").asLong() + ",\"queue\":\"" + queue + "\",\"type\":\"effect\","
                + "\"status\":\"queued\",\"priority\":-10,\"run_at\":\"2027-01-12T09:00:00Z\",\"attempts\":0,\"max_attempts\":3,"
                + "\"dedupe_key\":\"d\",\"enqueue_key\":\"e\",\"serialization_key\":\"s\",\"worker_id\":null,\"lease_until\":null,"
                + "\"last_error\":null,\"created_at\":\"").endsWith("\"started_at\":null,\"finished_at\":null,"
                + "\"payload\":{\"n\": 42},\"history\":[]}");
    }

    @Test
    void aDelayCountsFromNowAndNullMeansNothingWasSaid() throws Exception {
        Answer answer = api.post("/v1/jobs", """
                {"type": "effect", "delay_seconds": 3600, "run_at": null, "payload": null, "priority": null, "queue": null}""");

        assertThat(answer.status()).isEqualTo(201);
        assertThat(Duration.between(Instant.now(), Instant.parse(answer.string("run_at")))).isBetween(
                Duration.ofMinutes(59), Duration.ofMinutes(61));
    }

    /** The payload is the caller's data. As doubles, the first two numbers would arrive changed. */
    @Test
    void aPayloadKeepsEveryDigit() throws Exception {
        String payload = "{\"a\": 0.1000000000000000055, \"b\": 12345678901234567890.5, \"c\": 1.10, \"d\": [\"\\u20b9\", null, true]}";

        Answer answer = api.post("/v1/jobs", "{\"type\": \"effect\", \"payload\": " + payload + "}");

        assertThat(api.get(answer.location().orElseThrow()).text()).contains("\"payload\":" + payload.replace("\\u20b9", "₹"));
    }

    @Test
    void theSameRequestTwiceIsOneJob() throws Exception {
        String request = "{\"type\": \"effect\", \"queue\": \"" + queue + "\", \"payload\": {\"a\": 1, \"b\": 2}}";
        Answer first = api.post("/v1/jobs", request, "request-1");
        jdbc.sql("UPDATE jobs SET status = 'cancelled', finished_at = now() WHERE id = ?").param(first.get("id").asLong()).update();

        Answer again = api.post("/v1/jobs", request, "request-1");

        assertThat(again.status()).isEqualTo(200);
        assertThat(again.get("id")).isEqualTo(first.get("id"));
        assertThat(again.get("deduplicated").asBoolean()).isTrue();
        assertThat(again.string("status")).as("what has become of it").isEqualTo("cancelled");
        assertThat(jobsInTheQueue()).isEqualTo(1);
    }

    @Test
    void workThatIsPendingAnywayIsNotDoneTwice() throws Exception {
        String request = "{\"type\": \"effect\", \"queue\": \"" + queue + "\", \"dedupe_key\": \"report-7\"}";
        Answer first = api.post("/v1/jobs", request);

        Answer again = api.post("/v1/jobs", request);

        assertThat(again.status()).isEqualTo(200);
        assertThat(again.get("id")).isEqualTo(first.get("id"));
        assertThat(jobsInTheQueue()).isEqualTo(1);
    }

    @Test
    void aJobIsShownWithItsHistoryAndWithoutItsToken() throws Exception {
        long id = enqueue();
        run(id, "w1");
        jdbc.sql("UPDATE job_attempts SET outcome = 'failed', error = 'down', finished_at = now() WHERE job_id = ?").param(id).update();

        Answer job = api.get("/v1/jobs/" + id);

        assertThat(job.string("status") + " " + job.string("worker_id")).isEqualTo("running w1");
        assertThat(job.get("history")).hasSize(1);
        JsonNode attempt = job.get("history").get(0);
        assertThat(attempt.path("attempt").asInt() + " " + attempt.path("worker_id").asString() + " " + attempt.path("outcome").asString()
                + " " + attempt.path("error").asString()).isEqualTo("1 w1 failed down");
        assertThat(job.text()).doesNotContain("token");
    }

    @Test
    void jobsAreListedPageByPage() throws Exception {
        List<Long> jobs = List.of(enqueue(), enqueue(), enqueue());
        String path = "/v1/jobs?queue=" + queue + "&status=queued&type=effect&limit=2";

        Answer first = api.get(path);
        Answer second = api.get(path + "&after_id=" + first.get("next_after_id").asLong());

        assertThat(ids(first)).isEqualTo(jobs.subList(0, 2));
        assertThat(ids(second)).isEqualTo(jobs.subList(2, 3));
        assertThat(second.get("next_after_id").isNull()).as("this was the last page").isTrue();
        assertThat(first.get("jobs").get(0).has("payload")).isFalse();
        assertThat(ids(api.get("/v1/jobs?queue=" + queue + "&status=dead"))).isEmpty();
        assertThat(ids(api.get("/v1/jobs?queue=" + queue + "&type=effect_plain"))).isEmpty();
    }

    @Test
    void aWaitingJobIsCancelled() throws Exception {
        long id = enqueue();

        Answer answer = api.post("/v1/jobs/" + id + "/cancel");

        assertThat(answer.status()).isEqualTo(200);
        assertThat(answer.string("status")).isEqualTo("cancelled");
        assertThat(answer.get("id").asLong()).isEqualTo(id);
    }

    @Test
    void aDeadJobIsReplayed() throws Exception {
        long id = dead();

        Answer answer = api.post("/v1/jobs/" + id + "/replay");

        assertThat(answer.status()).isEqualTo(200);
        assertThat(answer.string("status") + " " + answer.get("attempts") + " of " + answer.get("max_attempts")).isEqualTo("queued 1 of 8");
    }

    @Test
    void theDeadJobsOfAQueueComeBackSpreadOverAMinuteOrAsLongAsAskedFor() throws Exception {
        List<Long> jobs = List.of(dead(), dead(), dead());

        Answer two = api.post("/v1/queues/" + queue + "/replay-dead?limit=2");

        assertThat(two.status()).isEqualTo(202);
        assertThat(two.text()).isEqualTo("{\"replayed\":2,\"skipped\":0}");
        assertThat(secondsUntil(jobs.get(0))).isBetween(-5L, 1L);
        assertThat(secondsUntil(jobs.get(1))).isBetween(20L, 31L);
        assertThat(api.get("/v1/jobs/" + jobs.get(2)).string("status")).isEqualTo("dead");

        api.post("/v1/queues/" + queue + "/replay-dead?spread_seconds=0");
        assertThat(secondsUntil(jobs.get(2))).isBetween(-5L, 1L);
    }

    // ---- helpers

    private long enqueue() throws Exception {
        return api.post("/v1/jobs", "{\"type\": \"effect\", \"queue\": \"" + queue + "\"}").get("id").asLong();
    }

    private void run(long id, String worker) {
        jdbc.sql("""
                WITH claimed AS (UPDATE jobs SET status = 'running', attempts = attempts + 1, lease_token = gen_random_uuid(),
                                   worker_id = ?, lease_until = now() + interval '1 hour' WHERE id = ? RETURNING *)
                INSERT INTO job_attempts (job_id, attempt_no, worker_id, lease_token)
                SELECT id, attempts, worker_id, lease_token FROM claimed""").params(worker, id).update();
    }

    private long dead() throws Exception {
        long id = enqueue();
        run(id, "w");
        jdbc.sql("UPDATE jobs SET status = 'dead', last_error = 'x', finished_at = now(), lease_token = NULL, worker_id = NULL,"
                + " lease_until = NULL WHERE id = ?").param(id).update();
        return id;
    }

    private long secondsUntil(long id) throws Exception {
        return Duration.between(Instant.now(), Instant.parse(api.get("/v1/jobs/" + id).string("run_at"))).toSeconds();
    }

    private long jobsInTheQueue() {
        return jdbc.sql("SELECT count(*) FROM jobs WHERE queue = ?").param(queue).query(Long.class).single();
    }

    private static List<Long> ids(Answer page) {
        return StreamSupport.stream(page.get("jobs").spliterator(), false).map(job -> job.path("id").asLong()).toList();
    }
}
