package io.github.shikharsinha7.taskrelay.app.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.shikharsinha7.taskrelay.app.TestDatabaseConfiguration;
import io.github.shikharsinha7.taskrelay.app.api.ApiClient.Answer;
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

/**
 * Schedules over HTTP when all is well, with the scheduler of this process at work beside it. The rules behind it are tested in the core:
 * ScheduleAdminTest and SchedulerTest.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "taskrelay.api.token=" + ApiClient.TOKEN)
@Import(TestDatabaseConfiguration.class)
class ScheduleApiTest {

    @LocalServerPort
    int port;

    @Autowired
    JdbcClient jdbc;

    private ApiClient api;
    private String name;

    @BeforeEach
    void aNameOfItsOwn() {
        api = new ApiClient(port);
        name = "s-" + UUID.randomUUID();
    }

    @Test
    void aScheduleIsCreatedWithWhatIsAskedForAndOtherwiseWithTheDefaults() throws Exception {
        Answer created = api.post("/v1/schedules", """
                {"name": "%s", "cron_expr": "0 0 0 1 1 *", "job_type": "effect", "timezone": "Asia/Kolkata", "payload": {"n": 1}}""".formatted(name));

        assertThat(created.status()).as(created.text()).isEqualTo(201);
        long id = created.get("id").asLong();
        assertThat(created.location()).contains("/v1/schedules/" + id);
        int year = jdbc.sql("SELECT extract(year FROM now() AT TIME ZONE 'Asia/Kolkata')::int").query(Integer.class).single();
        assertThat(created.text()).startsWith(("""
                {"id":%d,"name":"%s","cron_expr":"0 0 0 1 1 *","timezone":"Asia/Kolkata","queue":"default","job_type":"effect",\
                "missed_run_policy":"SKIP_TO_LATEST","catch_up_limit":10,"grace_seconds":60,"enabled":true,\
                "next_run_at":"%d-12-31T18:30:00Z","problem":null,"created_at":\"""").formatted(id, name, year)).endsWith(",\"payload\":{\"n\": 1}}");

        Answer found = api.get("/v1/schedules/" + id);
        assertThat(found.status()).isEqualTo(200);
        assertThat(found.text()).isEqualTo(created.text().replaceFirst("}$", ",\"runs\":[]}"));
        List<JsonNode> all = StreamSupport.stream(api.get("/v1/schedules").get("schedules").spliterator(), false).toList();
        assertThat(all).filteredOn(one -> one.path("id").asLong() == id).singleElement()
                .satisfies(one -> assertThat(one.has("payload")).as("a list leaves the payloads out").isFalse())
                .satisfies(one -> assertThat(one.path("name").asString()).isEqualTo(name));
    }

    /** From the request to the job, and then no more. */
    @Test
    void itRunsUntilItIsSwitchedOffAndShowsWhatItHasDone() throws Exception {
        String path = create("\"cron_expr\": \"* * * * * *\", \"job_type\": \"effect\"");
        await().untilAsserted(() -> assertThat(api.get(path).get("runs")).hasSizeGreaterThanOrEqualTo(2));

        Answer off = api.patch(path, "{\"enabled\": false}");

        assertThat(off.status()).isEqualTo(200);
        assertThat(off.get("enabled").asBoolean()).isFalse();
        assertThat(off.get("next_run_at").isNull()).as("it has no next time").isTrue();
        JsonNode runs = api.get(path).get("runs");
        JsonNode newest = runs.get(0);
        assertThat(newest.path("outcome").asString()).isEqualTo("ENQUEUED");
        assertThat(api.get("/v1/jobs/" + newest.path("job_id").asLong()).string("type")).isEqualTo("effect");
        assertThat(Instant.parse(newest.path("scheduled_for").asString())).isEqualTo(Instant.parse(runs.get(1).path("scheduled_for").asString()).plusSeconds(1));
        Thread.sleep(1500);
        assertThat(api.get(path).get("runs")).as("no more of them").isEqualTo(runs);

        assertThat(api.patch(path, "{\"enabled\": true}").get("next_run_at").isNull()).isFalse();
    }

    @Test
    void aPatchChangesWhatItSaysAndNothingElse() throws Exception {
        String path = create("\"cron_expr\": \"0 0 0 1 1 *\", \"job_type\": \"effect\", \"missed_run_policy\": \"IGNORE\", \"payload\": {\"n\": 1}");
        String before = api.get(path).text();

        assertThat(api.patch(path, "{}").status()).isEqualTo(200);
        assertThat(api.patch(path, "{\"payload\": null, \"enabled\": null}").status()).as("null is no answer either").isEqualTo(200);
        assertThat(api.get(path).text()).isEqualTo(before);

        Answer changed = api.patch(path, "{\"cron_expr\": \"0 0 12 1 1 *\", \"catch_up_limit\": 7, \"grace_seconds\": 5, \"missed_run_policy\": \"CATCH_UP\"}");
        assertThat(changed.string("cron_expr")).isEqualTo("0 0 12 1 1 *");
        assertThat(changed.string("next_run_at")).endsWith("-01-01T12:00:00Z");
        assertThat(changed.get("catch_up_limit") + " " + changed.get("grace_seconds") + " " + changed.string("missed_run_policy")).isEqualTo("7 5 CATCH_UP");
        assertThat(changed.string("name")).isEqualTo(name);
        assertThat(changed.get("payload").toString()).isEqualTo("{\"n\":1}");
    }

    /** Twice, one right after the other. Nearly always that's within one second, and if it isn't, the third time or the fourth will be. */
    @Test
    void aTriggerIsAcceptedOnceASecond() throws Exception {
        String path = create("\"cron_expr\": \"0 0 0 1 1 *\", \"job_type\": \"effect\", \"enabled\": false");
        await().untilAsserted(() -> {
            Answer first = api.post(path + "/trigger");
            Answer second = api.post(path + "/trigger");

            assertThat(first.status()).isEqualTo(202);
            assertThat(first.get("deduplicated").asBoolean()).isFalse();
            assertThat(second.status()).as("the same second").isEqualTo(200);
            assertThat(second.get("deduplicated").asBoolean()).isTrue();
            assertThat(second.get("job_id")).isEqualTo(first.get("job_id"));
            assertThat(second.string("scheduled_for")).isEqualTo(first.string("scheduled_for")).endsWith("Z");
            assertThat(api.get("/v1/jobs/" + first.get("job_id").asLong()).string("type")).isEqualTo("effect");
        });
    }

    @Test
    void aDeletedScheduleIsGoneAndItsJobIsNot() throws Exception {
        String path = create("\"cron_expr\": \"0 0 0 1 1 *\", \"job_type\": \"effect\"");
        long job = api.post(path + "/trigger").get("job_id").asLong();

        Answer deleted = api.send(api.request(path).DELETE());

        assertThat(deleted.status()).isEqualTo(204);
        assertThat(deleted.text()).isEmpty();
        assertThat(api.get(path).status()).isEqualTo(404);
        assertThat(api.get("/v1/jobs/" + job).string("status")).isEqualTo("queued");
    }

    /** Written with SQL, past every check. Whoever looks at it can see why it doesn't run. */
    @Test
    void aScheduleThatCannotRunSaysWhy() throws Exception {
        long id = jdbc.sql("""
                INSERT INTO schedules (name, cron_expr, queue, job_type, next_run_at) VALUES (?, '61 * * * * *', 'default', 'effect', now())
                RETURNING id""").param(name).query(Long.class).single();

        assertThat(api.get("/v1/schedules/" + id).string("problem")).contains("SecondOfMinute").contains("61 * * * * *");
        assertThat(api.patch("/v1/schedules/" + id, "{\"cron_expr\": \"1 * * * * *\"}").get("problem").isNull()).isTrue();

        jdbc.sql("UPDATE schedules SET job_type = '' WHERE id = ?").param(id).update();
        Answer refused = api.post("/v1/schedules/" + id + "/trigger");
        assertThat(refused.status() + " " + refused.string("code")).isEqualTo("400 INVALID_REQUEST");
        assertThat(refused.string("detail")).isEqualTo(api.get("/v1/schedules/" + id).string("problem")).contains("type must be");
    }

    private String create(String fields) throws Exception {
        Answer created = api.post("/v1/schedules", "{\"name\": \"" + name + "\", " + fields + "}");
        assertThat(created.status()).as(created.text()).isEqualTo(201);
        return created.location().orElseThrow();
    }
}
