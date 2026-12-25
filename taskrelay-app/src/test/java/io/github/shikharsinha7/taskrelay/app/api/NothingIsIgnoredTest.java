package io.github.shikharsinha7.taskrelay.app.api;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.app.TestDatabaseConfiguration;
import io.github.shikharsinha7.taskrelay.app.api.ApiClient.Answer;
import java.io.ByteArrayInputStream;
import java.net.http.HttpRequest.BodyPublisher;
import java.net.http.HttpRequest.BodyPublishers;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

/** What an endpoint doesn't know, it refuses, and then it hasn't done anything either. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "taskrelay.api.token=" + ApiClient.TOKEN)
@Import(TestDatabaseConfiguration.class)
class NothingIsIgnoredTest {

    @LocalServerPort
    int port;

    @Autowired
    @Qualifier("requestMappingHandlerMapping") // the health check has another one
    RequestMappingHandlerMapping endpoints;

    private ApiClient api;
    private String queue;
    private long job;

    @BeforeEach
    void aQueueWithAJob() throws Exception {
        api = new ApiClient(port);
        queue = "q-" + UUID.randomUUID();
        assertThat(api.put("/v1/queues/" + queue, "{}").status()).isEqualTo(201);
        job = api.post("/v1/jobs", "{\"type\": \"effect\", \"queue\": \"" + queue + "\"}").get("id").asLong();
    }

    /** The list comes from Spring, so an endpoint that's added next week is in it. */
    @Test
    void noEndpointAcceptsAParameterItDoesNotHave() throws Exception {
        List<String> all = endpoints.getHandlerMethods().keySet().stream()
                .flatMap(mapping -> mapping.getPatternValues().stream()
                        .flatMap(path -> mapping.getMethodsCondition().getMethods().stream().map(method -> method + " " + path)))
                .filter(endpoint -> endpoint.contains(" /v1/")).sorted().toList();
        assertThat(all).contains("GET /v1/jobs", "POST /v1/jobs/{id}/cancel", "PUT /v1/queues/{name}").hasSizeGreaterThanOrEqualTo(11);

        for (String endpoint : all) {
            String[] parts = endpoint.replace("{id}", "" + job).replace("{name}", queue).split(" ");
            boolean withBody = endpoint.equals("POST /v1/jobs") || parts[0].equals("PUT");
            BodyPublisher body = withBody ? BodyPublishers.ofString("{\"type\": \"effect\"}") : BodyPublishers.noBody();

            for (String parameter : List.of("surprise", "id", "name")) { // the last two are parts of paths
                Answer answer = api.send(api.request(parts[1] + "?" + parameter + "=1").header("Content-Type", "application/json")
                        .method(parts[0], body));

                assertRefused(answer, "unknown parameter \"" + parameter + "\"");
            }
        }
        nothingHasChanged();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "limit=5&limit=6     | the parameter limit is there 2 times",
            "type=a&type=b       | the parameter type is there 2 times",
            "after_id=           | the parameter after_id has no value",
            "queue               | the parameter queue has no value",
            "queue=%00           | the parameter queue contains the character NUL",
            "type=a%00b          | the parameter type contains the character NUL",
            "queue=%ff           | the parameters can't be read",
            "=5                  | the parameters can't be read"})
    void aParameterThatWouldNotMeanWhatItSays(String parameters, String detail) throws Exception {
        assertRefused(api.get("/v1/jobs?" + parameters), detail);
    }

    /** Sent with its length, and in chunks, where nobody knows the length beforehand. */
    @Test
    void aBodyThatNobodyWouldRead() throws Exception {
        byte[] body = "{\"seconds\": 60}".getBytes();
        for (String path : List.of("/v1/queues/" + queue + "/pause", "/v1/queues/" + queue + "/resume", "/v1/jobs/" + job + "/cancel",
                "/v1/jobs/" + job + "/replay", "/v1/queues/" + queue + "/replay-dead")) {
            for (BodyPublisher publisher : Stream.of(BodyPublishers.ofByteArray(body),
                    BodyPublishers.ofInputStream(() -> new ByteArrayInputStream(body))).toList()) {
                assertRefused(api.send(api.request(path).header("Content-Type", "application/json").POST(publisher)), "must not have a body");
            }
        }
        nothingHasChanged();
    }

    /** What {@code curl -d limit=5} sends. The servlet container makes parameters of it, so they are treated like the others. */
    @Test
    void aFormIsParametersToo() throws Exception {
        assertThat(form("limit=5").text()).isEqualTo("{\"replayed\":0,\"skipped\":0}");
        assertRefused(form("limits=5"), "unknown parameter \"limits\"");
        assertRefused(form("limit=0"), "limit must be from 1 to 1000");
    }

    private Answer form(String fields) throws Exception {
        return api.send(api.request("/v1/queues/" + queue + "/replay-dead").header("Content-Type", "application/x-www-form-urlencoded")
                .POST(BodyPublishers.ofString(fields)));
    }

    private void nothingHasChanged() throws Exception {
        assertThat(api.get("/v1/queues/" + queue).get("paused").asBoolean()).isFalse();
        assertThat(api.get("/v1/jobs/" + job).string("status")).isEqualTo("queued");
    }

    private static void assertRefused(Answer answer, String detail) {
        assertThat(answer.status()).as(answer.text()).isEqualTo(400);
        assertThat(answer.string("code")).isEqualTo("INVALID_REQUEST");
        assertThat(answer.string("detail")).contains(detail);
    }
}
