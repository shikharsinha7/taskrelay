package io.github.shikharsinha7.taskrelay.app.api;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.app.TestDatabaseConfiguration;
import io.github.shikharsinha7.taskrelay.app.api.ApiClient.Answer;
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

/** Queues over HTTP when all is well. The rules behind it are tested in the core: QueueAdminTest and ChangedQueueTest. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "taskrelay.api.token=" + ApiClient.TOKEN)
@Import(TestDatabaseConfiguration.class)
class QueueApiTest {

    @LocalServerPort
    int port;

    @Autowired
    JdbcClient jdbc;

    private ApiClient api;
    private String queue;
    private String path;

    @BeforeEach
    void aNameOfItsOwn() {
        api = new ApiClient(port);
        queue = "q-" + UUID.randomUUID();
        path = "/v1/queues/" + queue;
    }

    @Test
    void aQueueIsCreatedWithWhatIsAskedForAndOtherwiseWithTheDefaults() throws Exception {
        Answer created = api.put(path, "{\"lease_seconds\": 90}");

        assertThat(created.status()).isEqualTo(201);
        assertThat(created.location()).contains(path);
        assertThat(created.contentType()).contains("application/json");
        String createdAt = jdbc.sql("SELECT to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI') FROM queues WHERE name = ?")
                .param(queue).query(String.class).single();
        assertThat(created.text()).startsWith("{\"name\":\"" + queue + "\",\"max_attempts\":20,\"lease_seconds\":90,\"paused\":false,"
                + "\"created_at\":\"" + createdAt).endsWith("Z\",\"depth\":{\"queued\":0,\"running\":0,\"dead\":0}}");
        assertThat(api.get(created.location().orElseThrow()).text()).isEqualTo(created.text());
    }

    /** The one that matters most: somebody changes the lease of a queue that somebody else has paused. */
    @Test
    void aPutThatDoesNotMentionThePauseDoesNotEndIt() throws Exception {
        api.put(path, "{\"max_attempts\": 7, \"lease_seconds\": 90, \"paused\": true}");

        Answer changed = api.put(path, "{\"lease_seconds\": 10}");
        assertThat(changed.status()).as("it was there already").isEqualTo(200);
        assertThat(changed.location()).isEmpty();
        assertThat(settings(changed)).isEqualTo("7 10 true");

        assertThat(settings(api.put(path, "{\"max_attempts\": 8, \"paused\": null}"))).as("null is no answer either").isEqualTo("8 10 true");
        assertThat(settings(api.put(path, "{}"))).isEqualTo("8 10 true");
        assertThat(settings(api.put(path, "{\"paused\": false}"))).isEqualTo("8 10 false");
    }

    @Test
    void aQueueIsPausedAndResumedAndTheAnswerSaysWhatIsStillThere() throws Exception {
        api.put(path, "{\"max_attempts\": 7}");
        api.post("/v1/jobs", "{\"type\": \"effect\", \"queue\": \"" + queue + "\"}");
        api.post("/v1/jobs", "{\"type\": \"effect\", \"queue\": \"" + queue + "\", \"serialization_key\": \"a\"}");
        jdbc.sql("""
                UPDATE jobs SET status = 'running', attempts = 1, lease_token = gen_random_uuid(), worker_id = 'w', lease_until = now()
                WHERE queue = ? AND serialization_key = 'a'""").param(queue).update();

        Answer paused = api.post(path + "/pause");
        assertThat(paused.status()).isEqualTo(200);
        assertThat(settings(paused)).isEqualTo("7 30 true");
        assertThat(paused.get("depth").toString()).isEqualTo("{\"queued\":1,\"running\":1,\"dead\":0}");
        assertThat(api.post("/v1/jobs", "{\"type\": \"effect\", \"queue\": \"" + queue + "\"}").status()).as("jobs are still accepted").isEqualTo(201);
        assertThat(api.post(path + "/pause").status()).as("twice").isEqualTo(200);

        Answer resumed = api.post(path + "/resume");
        assertThat(resumed.status()).isEqualTo(200);
        assertThat(settings(resumed)).isEqualTo("7 30 false");
        assertThat(resumed.get("depth").path("queued").asInt()).isEqualTo(2);
    }

    @Test
    void allQueuesAreListed() throws Exception {
        api.put(path, "{\"paused\": true}");

        Answer all = api.get("/v1/queues");

        assertThat(all.status()).isEqualTo(200);
        List<JsonNode> queues = StreamSupport.stream(all.get("queues").spliterator(), false).toList();
        assertThat(queues).extracting(one -> one.path("name").asString()).contains("default", queue);
        assertThat(queues).filteredOn(one -> one.path("name").asString().equals(queue)).singleElement()
                .isEqualTo(ApiClient.parse(api.get(path).text()));
    }

    private static String settings(Answer queue) {
        return queue.get("max_attempts") + " " + queue.get("lease_seconds") + " " + queue.get("paused");
    }
}
