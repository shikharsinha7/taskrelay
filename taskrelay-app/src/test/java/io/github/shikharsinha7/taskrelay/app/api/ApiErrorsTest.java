package io.github.shikharsinha7.taskrelay.app.api;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariDataSource;
import io.github.shikharsinha7.taskrelay.app.TestDatabaseConfiguration;
import io.github.shikharsinha7.taskrelay.app.api.ApiClient.Answer;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import java.net.http.HttpRequest.BodyPublishers;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Every {@link ErrorCode} over real HTTP: the status, the code, and a body that is problem+json. The last test fails if there is a
 * code that none of the others has provoked.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "taskrelay.api.token=" + ApiClient.TOKEN)
@Import(TestDatabaseConfiguration.class)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class ApiErrorsTest {

    private static final Set<ErrorCode> SEEN = EnumSet.noneOf(ErrorCode.class);

    @LocalServerPort
    int port;

    @Autowired
    JdbcClient jdbc;

    @Autowired
    DataSource pool;

    private ApiClient api;
    private String queue;

    @BeforeEach
    void aQueueOfItsOwn() {
        api = new ApiClient(port);
        queue = "q-" + UUID.randomUUID();
        jdbc.sql("INSERT INTO queues (name) VALUES (?)").param(queue).update();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
            "                                                                | the body must be a JSON object",
            "[]                                                              | the body must be a JSON object",
            "{\"type\": \"effect\"                                           | the body is not valid JSON",
            "{\"type\": \"effect\"} {}                                       | the body is not valid JSON",
            "{\"type\": \"effect\", \"type\": \"effect\"}                    | the body is not valid JSON",
            "{\"type\": \"effect\", \"payload\": {\"a\": 1, \"a\": 2}}       | the body is not valid JSON",
            "{\"type\": \"effect\", \"dedup_key\": \"x\"}                    | unknown field \"dedup_key\"",
            "{}                                                              | type is missing",
            "{\"type\": 5}                                                   | type must be a string",
            "{\"type\": \"effect\", \"priority\": \"5\"}                     | priority must be a whole number",
            "{\"type\": \"effect\", \"priority\": 5.0}                       | priority must be a whole number",
            "{\"type\": \"effect\", \"delay_seconds\": 99999999999}          | delay_seconds is out of range",
            "{\"type\": \"effect\", \"delay_seconds\": -1}                   | delay must not be negative",
            "{\"type\": \"effect\", \"max_attempts\": 101}                   | max attempts must be from 1 to 100, not 101",
            "{\"type\": \"effect\", \"run_at\": \"tomorrow\"}                | run_at must be a time with its offset",
            "{\"type\": \"effect\", \"run_at\": \"2027-01-12T09:00:00\"}     | run_at must be a time with its offset",
            "{\"type\": \"effect\", \"run_at\": \"+12027-01-12T09:00:00Z\"}  | the time to run at must be from 1970 to 9999",
            "{\"type\": \"effect\", \"run_at\": \"2027-01-12T09:00:00Z\", \"delay_seconds\": 5} | a time to run at or a delay, not both",
            "{\"type\": \"effect\", \"queue\": \"\"}                         | queue must be 1 to 200 characters",
            "{\"type\": \"effect\", \"dedupe_key\": \" \"}                   | dedupe key must be 1 to 200 characters",
            "{\"type\": \"effect\", \"dedupe_key\": \"a\\u0000b\"}           | PostgreSQL can't store this job",
            "{\"type\": \"effect\", \"payload\": \"\\u0000\"}                | payload is not JSON that PostgreSQL can store",
            "{\"type\": \"effect\", \"payload\": {\"n\": 1e999999}}          | PostgreSQL can't store this job"})
    void aBodyThatMakesNoSense(String body, String detail) throws Exception {
        long before = jdbc.sql("SELECT count(*) FROM jobs").query(Long.class).single();

        Answer answer = api.post("/v1/jobs", body == null ? "" : body);

        assertProblem(answer, 400, ErrorCode.INVALID_REQUEST).contains(detail);
        assertThat(jdbc.sql("SELECT count(*) FROM jobs").query(Long.class).single()).isEqualTo(before);
    }

    @ParameterizedTest
    @ValueSource(strings = {"/v1/jobs/abc", "/v1/jobs/99999999999999999999", "/v1/jobs?limit=0", "/v1/jobs?limit=201", "/v1/jobs?limit=x",
            "/v1/jobs?after_id=x", "/v1/jobs?status=done", "/v1/jobs?state=dead"})
    void aPathOrAParameterThatMakesNoSense(String path) throws Exception {
        assertProblem(api.get(path), 400, ErrorCode.INVALID_REQUEST);
    }

    @ParameterizedTest
    @ValueSource(strings = {"limit=0", "limit=1001", "spread_seconds=-1", "spread_seconds=86401", "spread_seconds=9223372036854775807",
            "spread_second=3600"})
    void aBulkReplayThatMakesNoSense(String parameters) throws Exception {
        assertProblem(api.post("/v1/queues/" + queue + "/replay-dead?" + parameters), 400, ErrorCode.INVALID_REQUEST);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
            "                               | the body must be a JSON object",
            "{\"max_attempts\": 0}          | max attempts must be from 1 to 100, not 0",
            "{\"max_attempts\": 101}        | max attempts must be from 1 to 100, not 101",
            "{\"max_attempts\": \"5\"}      | max_attempts must be a whole number",
            "{\"lease_seconds\": 0}         | the lease must be from 1 to 3600 seconds",
            "{\"lease_seconds\": 3601}      | the lease must be from 1 to 3600 seconds",
            "{\"lease_seconds\": 1.5}       | lease_seconds must be a whole number",
            "{\"paused\": \"false\"}        | paused must be true or false",
            "{\"paused\": 0}                | paused must be true or false",
            "{\"pause\": true}              | unknown field \"pause\"",
            "{\"paused\": true, \"max_attempts\": 0} | max attempts must be from 1 to 100, not 0"})
    void settingsOfAQueueThatMakeNoSense(String body, String detail) throws Exception {
        String before = api.get("/v1/queues/" + queue).text();

        assertProblem(api.put("/v1/queues/" + queue, body == null ? "" : body), 400, ErrorCode.INVALID_REQUEST).contains(detail);

        assertThat(api.get("/v1/queues/" + queue).text()).as("nothing has changed").isEqualTo(before);
    }

    @Test
    void aNameThatANewQueueCannotHave() throws Exception {
        for (String name : List.of("a%20b", "a,b", "-a", "%C3%9C", "x".repeat(201))) {
            assertProblem(api.put("/v1/queues/" + name, "{}"), 400, ErrorCode.INVALID_REQUEST).contains("the name of a queue is made of");
        }
    }

    @Test
    void aKeyThatIsTooLong() throws Exception {
        assertProblem(api.post("/v1/jobs", "{\"type\": \"effect\"}", "x".repeat(201)), 400, ErrorCode.INVALID_REQUEST)
                .contains("Idempotency-Key must be 1 to 200 characters");
    }

    @ParameterizedTest
    @ValueSource(ints = {11, -11, Integer.MIN_VALUE})
    void aPriorityOutsideTheLimits(int priority) throws Exception {
        assertProblem(api.post("/v1/jobs", "{\"type\": \"effect\", \"priority\": " + priority + "}"), 400, ErrorCode.INVALID_PRIORITY)
                .contains("priority must be from -10 to 10, not " + priority);
    }

    @Test
    void noToken() throws Exception {
        assertProblem(api.send(api.anonymous("/v1/jobs")), 401, ErrorCode.UNAUTHENTICATED);
    }

    @Test
    void aJobThatIsNotThere() throws Exception {
        assertProblem(api.get("/v1/jobs/-1"), 404, ErrorCode.JOB_NOT_FOUND).contains("no job -1");
        assertProblem(api.post("/v1/jobs/-1/cancel"), 404, ErrorCode.JOB_NOT_FOUND);
        assertProblem(api.post("/v1/jobs/-1/replay"), 404, ErrorCode.JOB_NOT_FOUND);
    }

    @Test
    void aQueueThatIsNotThere() throws Exception {
        assertProblem(api.post("/v1/jobs", "{\"type\": \"effect\", \"queue\": \"emial\"}"), 404, ErrorCode.QUEUE_NOT_FOUND)
                .contains("no queue called emial");
        assertProblem(api.post("/v1/queues/emial/replay-dead"), 404, ErrorCode.QUEUE_NOT_FOUND);
        assertProblem(api.get("/v1/queues/emial"), 404, ErrorCode.QUEUE_NOT_FOUND);
        assertProblem(api.post("/v1/queues/emial/pause"), 404, ErrorCode.QUEUE_NOT_FOUND).contains("no queue called emial");
        assertProblem(api.post("/v1/queues/emial/resume"), 404, ErrorCode.QUEUE_NOT_FOUND);
        assertThat(jdbc.sql("SELECT count(*) FROM queues WHERE name = 'emial'").query(Long.class).single()).isZero();
    }

    @Test
    void aJobInAnotherStateThanItShouldBe() throws Exception {
        long id = enqueue("");
        Answer notDead = api.post("/v1/jobs/" + id + "/replay");
        assertProblem(notDead, 409, ErrorCode.JOB_NOT_DEAD);
        assertThat(notDead.string("status_of_job")).isEqualTo("queued");

        api.post("/v1/jobs/" + id + "/cancel");
        Answer notCancellable = api.post("/v1/jobs/" + id + "/cancel");
        assertProblem(notCancellable, 409, ErrorCode.JOB_NOT_CANCELLABLE);
        assertThat(notCancellable.string("status_of_job")).isEqualTo("cancelled");
    }

    @Test
    void aDeadJobWhoseDedupeKeyIsTaken() throws Exception {
        long dead = enqueue(", \"dedupe_key\": \"report-7\"");
        jdbc.sql("UPDATE jobs SET status = 'running', attempts = 1, lease_token = gen_random_uuid(), worker_id = 'w', lease_until = now()"
                + " WHERE id = ?").param(dead).update();
        jdbc.sql("UPDATE jobs SET status = 'dead', last_error = 'x', finished_at = now(), lease_token = NULL, worker_id = NULL,"
                + " lease_until = NULL WHERE id = ?").param(dead).update();
        long newer = enqueue(", \"dedupe_key\": \"report-7\"");

        Answer answer = api.post("/v1/jobs/" + dead + "/replay");

        assertProblem(answer, 409, ErrorCode.DEDUPE_KEY_TAKEN);
        assertThat(answer.get("other_job_id").asLong()).isEqualTo(newer);
        assertThat(api.post("/v1/queues/" + queue + "/replay-dead").text()).as("in bulk it is only skipped")
                .isEqualTo("{\"replayed\":0,\"skipped\":1}");
    }

    @Test
    void aPayloadOrARequestThatIsTooLarge() throws Exception {
        String justRight = "{\"type\": \"effect\", \"queue\": \"" + queue + "\", \"payload\": \"" + "x".repeat(64 * 1024 - 2) + "\"}";
        assertThat(api.post("/v1/jobs", justRight).status()).isEqualTo(201);

        assertProblem(api.post("/v1/jobs", justRight.replace("\"}", "x\"}")), 413, ErrorCode.PAYLOAD_TOO_LARGE)
                .contains("payload is 65537 bytes; the limit is 65536");
        assertProblem(api.post("/v1/jobs", " ".repeat(512 * 1024) + justRight), 413, ErrorCode.PAYLOAD_TOO_LARGE)
                .contains("the request is larger than 524288 bytes");
    }

    @Test
    void anIdempotencyKeyThatBelongsToAnotherJob() throws Exception {
        String request = "{\"type\": \"effect\", \"queue\": \"" + queue + "\", \"payload\": {\"n\": 1}}";
        long first = api.post("/v1/jobs", request, "request-1").get("id").asLong();

        for (String other : List.of(request.replace("1}", "2}"), request.replace("\"effect\"", "\"effect_slow\""))) {
            Answer answer = api.post("/v1/jobs", other, "request-1");

            assertProblem(answer, 422, ErrorCode.IDEMPOTENCY_KEY_REUSED);
            assertThat(answer.get("other_job_id").asLong()).isEqualTo(first);
        }
        assertThat(jdbc.sql("SELECT count(*) FROM jobs WHERE queue = ?").param(queue).query(Long.class).single()).isEqualTo(1);
    }

    @Test
    void aTypeWithoutAHandler() throws Exception {
        assertProblem(api.post("/v1/jobs", "{\"type\": \"efect\"}"), 422, ErrorCode.UNKNOWN_JOB_TYPE)
                .contains("no handler for jobs of type \"efect\"");
    }

    /** Each is sent as a new schedule and as a change to one that is there, and neither does anything. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
            "\"cron_expr\": \"0 2 * * *\"           | INVALID_CRON     | must consist of 6 fields (found 5",
            "\"cron_expr\": \"61 * * * * *\"        | INVALID_CRON     | (valid values 0 - 59): 61",
            "\"cron_expr\": \"\"                    | INVALID_CRON     | must not be empty",
            "\"cron_expr\": \"0 0 0 30 2 *\"        | INVALID_CRON     | \"0 0 0 30 2 *\" is never due",
            "\"timezone\": \"Mars/Base\"            | INVALID_TIMEZONE | no time zone \"Mars/Base\"",
            "\"timezone\": \"IST\"                  | INVALID_TIMEZONE | such as UTC, Asia/Kolkata",
            "\"job_type\": \"efect\"                | UNKNOWN_JOB_TYPE | no handler for jobs of type \"efect\"",
            "\"queue\": \"emial\"                   | QUEUE_NOT_FOUND  | no queue called emial",
            "\"queue\": \"\"                        | INVALID_REQUEST  | queue must be 1 to 200 characters",
            "\"name\": \" \"                        | INVALID_REQUEST  | name must be 1 to 200 characters",
            "\"name\": \"a\\u0000b\"                | INVALID_REQUEST  | PostgreSQL can't store this schedule",
            "\"payload\": \"\\u0000\"               | INVALID_REQUEST  | payload is not JSON that PostgreSQL can store",
            "\"missed_run_policy\": \"catch_up\"    | INVALID_REQUEST  | must be CATCH_UP, SKIP_TO_LATEST or IGNORE",
            "\"catch_up_limit\": 0                  | INVALID_REQUEST  | the catch-up limit must be from 1 to 1000, not 0",
            "\"catch_up_limit\": 1001               | INVALID_REQUEST  | the catch-up limit must be from 1 to 1000, not 1001",
            "\"grace_seconds\": -1                  | INVALID_REQUEST  | the grace must not be negative",
            "\"grace_seconds\": 1.5                 | INVALID_REQUEST  | grace_seconds must be a whole number",
            "\"enabled\": \"yes\"                   | INVALID_REQUEST  | enabled must be true or false",
            "\"cron\": \"* * * * * *\"              | INVALID_REQUEST  | unknown field \"cron\""})
    void aScheduleThatMakesNoSense(String field, ErrorCode code, String detail) throws Exception {
        String key = field.substring(0, field.indexOf(':'));
        String other = schedule("");
        String fields = "\"name\": \"new-" + queue + "\", \"cron_expr\": \"0 0 2 * * *\", \"job_type\": \"effect\"";
        String complete = "{" + (fields.contains(key + ":") ? fields.replaceFirst(key + ": \"[^\"]*\"", Matcher.quoteReplacement(field))
                : fields + ", " + field) + "}";
        String before = api.get("/v1/schedules").text();

        for (Answer answer : List.of(api.post("/v1/schedules", complete), api.patch(other, "{" + field + "}"))) {
            assertProblem(answer, switch (code) {
                case UNKNOWN_JOB_TYPE -> 422;
                case QUEUE_NOT_FOUND -> 404;
                default -> 400;
            }, code).contains(detail);
        }
        assertThat(api.get("/v1/schedules").text()).as("nothing has changed").isEqualTo(before);
    }

    @Test
    void aScheduleWithoutWhatItNeeds() throws Exception {
        assertProblem(api.post("/v1/schedules", "{\"cron_expr\": \"0 0 2 * * *\", \"job_type\": \"effect\"}"), 400, ErrorCode.INVALID_REQUEST)
                .contains("name is missing");
        assertProblem(api.post("/v1/schedules", "{\"name\": \"x\", \"job_type\": \"effect\"}"), 400, ErrorCode.INVALID_REQUEST)
                .contains("the cron expression is missing");
        assertProblem(api.post("/v1/schedules", "{\"name\": \"x\", \"cron_expr\": \"0 0 2 * * *\"}"), 400, ErrorCode.INVALID_REQUEST)
                .contains("the type of the jobs is missing");
        assertProblem(api.post("/v1/schedules", ""), 400, ErrorCode.INVALID_REQUEST);
        assertProblem(api.patch(schedule(""), "{\"payload\": \"" + "x".repeat(64 * 1024) + "\"}"), 413, ErrorCode.PAYLOAD_TOO_LARGE);
    }

    @Test
    void aScheduleThatIsNotThere() throws Exception {
        assertProblem(api.get("/v1/schedules/-1"), 404, ErrorCode.SCHEDULE_NOT_FOUND).contains("no schedule -1");
        assertProblem(api.patch("/v1/schedules/-1", "{}"), 404, ErrorCode.SCHEDULE_NOT_FOUND);
        assertProblem(api.post("/v1/schedules/-1/trigger"), 404, ErrorCode.SCHEDULE_NOT_FOUND);
        assertProblem(api.send(api.request("/v1/schedules/-1").DELETE()), 404, ErrorCode.SCHEDULE_NOT_FOUND);
        assertProblem(api.get("/v1/schedules/nightly"), 400, ErrorCode.INVALID_REQUEST);
    }

    @Test
    void aNameThatAnotherScheduleHas() throws Exception {
        String name = api.get(schedule("")).string("name");

        assertProblem(api.post("/v1/schedules", "{\"name\": \"" + name + "\", \"cron_expr\": \"0 0 2 * * *\", \"job_type\": \"effect\"}"), 409,
                ErrorCode.SCHEDULE_NAME_TAKEN).contains("a schedule called \"" + name + "\" already");
        assertProblem(api.patch(schedule("-2"), "{\"name\": \"" + name + "\"}"), 409, ErrorCode.SCHEDULE_NAME_TAKEN);
    }

    /** A bug, here a query about a table that is gone. The answer gives nothing away. */
    @Test
    void aBug() throws Exception {
        long id = enqueue("");
        jdbc.sql("ALTER TABLE job_attempts RENAME TO gone").update();
        try {
            Answer answer = api.get("/v1/jobs/" + id);

            assertProblem(answer, 500, ErrorCode.INTERNAL).isEqualTo("internal error");
            assertThat(answer.text()).doesNotContain("job_attempts", "Exception", "SELECT");
        } finally {
            jdbc.sql("ALTER TABLE gone RENAME TO job_attempts").update();
        }
        assertThat(api.get("/v1/jobs/" + id).status()).isEqualTo(200);
    }

    @Test
    void aDatabaseThatIsAwayForAWhile() throws Exception {
        long id = enqueue("");
        String name = jdbc.sql("SELECT current_database()").query(String.class).single();
        try (Connection server = TestDatabase.createEmpty().connect(); var statement = server.createStatement()) {
            statement.execute("ALTER DATABASE " + name + " ALLOW_CONNECTIONS false");
            try {
                statement.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '" + name + "'");

                assertProblem(api.get("/v1/jobs/" + id), 503, ErrorCode.TRY_AGAIN).doesNotContain(name);
            } finally {
                statement.execute("ALTER DATABASE " + name + " ALLOW_CONNECTIONS true");
            }
        }
        // The pool doesn't look whether a connection is still alive if it was used in the last half second. The dead ones would
        // cost the next few requests a 503 each, and in a test that would be the next tests.
        pool.unwrap(HikariDataSource.class).getHikariPoolMXBean().softEvictConnections();
        assertThat(api.get("/v1/jobs/" + id).status()).as("and back again").isEqualTo(200);
    }

    /** The database is fine, but all connections of this process are busy. */
    @Test
    void aPoolWithoutAFreeConnection() throws Exception {
        List<Connection> all = new ArrayList<>();
        try {
            for (int i = 0; i < pool.unwrap(HikariDataSource.class).getMaximumPoolSize(); i++) {
                all.add(pool.getConnection());
            }

            assertProblem(api.get("/v1/jobs"), 503, ErrorCode.TRY_AGAIN);
        } finally {
            for (Connection connection : all) {
                connection.close();
            }
        }
        assertThat(api.get("/v1/jobs").status()).as("and with free ones again").isEqualTo(200);
    }

    /** Some producer has enqueued a job with this key and doesn't commit. Nobody knows yet whether the key is taken. */
    @Test
    void aKeyThatSomebodyHoldsInAnOpenTransaction() throws Exception {
        try (Connection open = pool.getConnection()) {
            open.setAutoCommit(false);
            try (var insert = open.prepareStatement("INSERT INTO jobs (queue, type, dedupe_key) VALUES (?, 'effect', 'held')")) {
                insert.setString(1, queue);
                insert.executeUpdate();
            }

            assertProblem(api.post("/v1/jobs", "{\"type\": \"effect\", \"queue\": \"" + queue + "\", \"dedupe_key\": \"held\"}"),
                    503, ErrorCode.TRY_AGAIN);

            open.rollback();
            open.setAutoCommit(true);
        }
    }

    /** What Spring refuses by itself looks the same, with the name of the status as its code. */
    @Test
    void whatSpringRefusesIsAProblemToo() throws Exception {
        for (Answer answer : List.of(
                api.get("/v1/nothing"),
                api.send(api.request("/v1/jobs").DELETE()),
                api.send(api.request("/v1/jobs").header("Content-Type", "text/plain").POST(BodyPublishers.ofString("{}"))))) {
            assertThat(answer.contentType()).contains("application/problem+json");
            assertThat(answer.get("status").asInt()).isEqualTo(answer.status());
        }
        assertThat(api.get("/v1/nothing").string("code")).isEqualTo("NOT_FOUND");
        assertThat(api.send(api.request("/v1/jobs").DELETE()).string("code")).isEqualTo("METHOD_NOT_ALLOWED");
    }

    @Test
    @Order(Integer.MAX_VALUE)
    void everyErrorCodeHasBeenSeen() {
        assertThat(SEEN).containsExactlyInAnyOrder(ErrorCode.values());
    }

    private long enqueue(String more) throws Exception {
        Answer answer = api.post("/v1/jobs", "{\"type\": \"effect\", \"queue\": \"" + queue + "\"" + more + "}");
        assertThat(answer.status()).isEqualTo(201);
        return answer.get("id").asLong();
    }

    /** Returns the path of a schedule that's due once a year. */
    private String schedule(String suffix) throws Exception {
        Answer created = api.post("/v1/schedules", "{\"name\": \"" + queue + suffix + "\", \"cron_expr\": \"0 0 0 1 1 *\", \"job_type\": \"effect\"}");
        assertThat(created.status()).as(created.text()).isEqualTo(201);
        return created.location().orElseThrow();
    }

    /** Returns the detail, for a closer look. */
    private static org.assertj.core.api.AbstractStringAssert<?> assertProblem(Answer answer, int status, ErrorCode code) {
        assertThat(answer.status()).as(answer.text()).isEqualTo(status);
        assertThat(answer.contentType()).contains("application/problem+json");
        assertThat(answer.string("code")).isEqualTo(code.name());
        assertThat(answer.get("status").asInt()).isEqualTo(status);
        assertThat(answer.string("title")).isNotBlank();
        SEEN.add(code);
        return assertThat(answer.string("detail"));
    }
}
