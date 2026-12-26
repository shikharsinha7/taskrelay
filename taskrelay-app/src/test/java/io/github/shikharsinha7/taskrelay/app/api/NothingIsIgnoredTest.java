package io.github.shikharsinha7.taskrelay.app.api;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.app.TestDatabaseConfiguration;
import io.github.shikharsinha7.taskrelay.app.api.ApiClient.Answer;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.net.http.HttpRequest.BodyPublisher;
import java.net.http.HttpRequest.BodyPublishers;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Predicate;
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
import org.springframework.web.method.HandlerMethod;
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
    private long schedule;

    @BeforeEach
    void aQueueWithAJob() throws Exception {
        api = new ApiClient(port);
        queue = "q-" + UUID.randomUUID();
        assertThat(api.put("/v1/queues/" + queue, "{}").status()).isEqualTo(201);
        job = api.post("/v1/jobs", "{\"type\": \"effect\", \"queue\": \"" + queue + "\"}").get("id").asLong();
        schedule = api.post("/v1/schedules", "{\"name\": \"" + queue + "\", \"cron_expr\": \"0 0 0 1 1 *\", \"job_type\": \"effect\"}").get("id").asLong();
    }

    /** The list comes from Spring, so an endpoint that's added next week is in it. */
    @Test
    void noEndpointAcceptsAParameterItDoesNotHave() throws Exception {
        List<String> all = endpoints(_ -> true);
        assertThat(all).contains("GET /v1/jobs", "POST /v1/jobs/{id}/cancel", "PUT /v1/queues/{name}", "GET /v1/schedules", "POST /v1/schedules",
                "GET /v1/schedules/{id}", "PATCH /v1/schedules/{id}", "DELETE /v1/schedules/{id}", "POST /v1/schedules/{id}/trigger").hasSizeGreaterThanOrEqualTo(17);
        List<String> withBody = endpoints(NothingIsIgnoredTest::readsABody);
        assertThat(withBody).containsExactly("PATCH /v1/schedules/{id}", "POST /v1/jobs", "POST /v1/schedules", "PUT /v1/queues/{name}");

        for (String endpoint : all) {
            String[] parts = concrete(endpoint);
            BodyPublisher body = withBody.contains(endpoint) ? BodyPublishers.ofString("{}") : BodyPublishers.noBody();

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
        List<String> withoutBody = endpoints(method -> !readsABody(method));
        assertThat(withoutBody).contains("POST /v1/queues/{name}/pause", "POST /v1/schedules/{id}/trigger", "DELETE /v1/schedules/{id}")
                .hasSizeGreaterThanOrEqualTo(13);
        for (String endpoint : withoutBody) {
            String[] parts = concrete(endpoint);
            for (BodyPublisher publisher : Stream.of(BodyPublishers.ofByteArray(body),
                    BodyPublishers.ofInputStream(() -> new ByteArrayInputStream(body))).toList()) {
                assertRefused(api.send(api.request(parts[1]).header("Content-Type", "application/json").method(parts[0], publisher)), "must not have a body");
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

    /** "GET /v1/jobs" and so on, for the methods that are like this. */
    private List<String> endpoints(Predicate<HandlerMethod> filter) {
        return endpoints.getHandlerMethods().entrySet().stream().filter(endpoint -> filter.test(endpoint.getValue())).map(Map.Entry::getKey)
                .flatMap(mapping -> mapping.getPatternValues().stream()
                        .flatMap(path -> mapping.getMethodsCondition().getMethods().stream().map(method -> method + " " + path)))
                .filter(endpoint -> endpoint.contains(" /v1/")).sorted().toList();
    }

    private static boolean readsABody(HandlerMethod endpoint) {
        return Stream.of(endpoint.getMethodParameters()).anyMatch(parameter -> parameter.getParameterType() == InputStream.class);
    }

    /** The method and the path, with something that's really there. */
    private String[] concrete(String endpoint) {
        return endpoint.replace("{id}", "" + (endpoint.contains("/schedules/") ? schedule : job)).replace("{name}", queue).split(" ");
    }

    private Answer form(String fields) throws Exception {
        return api.send(api.request("/v1/queues/" + queue + "/replay-dead").header("Content-Type", "application/x-www-form-urlencoded")
                .POST(BodyPublishers.ofString(fields)));
    }

    private void nothingHasChanged() throws Exception {
        assertThat(api.get("/v1/queues/" + queue).get("paused").asBoolean()).isFalse();
        assertThat(api.get("/v1/jobs/" + job).string("status")).isEqualTo("queued");
        assertThat(api.get("/v1/schedules/" + schedule).get("runs")).as("still there, and not triggered").isEmpty();
    }

    private static void assertRefused(Answer answer, String detail) {
        assertThat(answer.status()).as(answer.text()).isEqualTo(400);
        assertThat(answer.string("code")).isEqualTo("INVALID_REQUEST");
        assertThat(answer.string("detail")).contains(detail);
    }
}
