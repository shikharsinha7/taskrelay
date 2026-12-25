package io.github.shikharsinha7.taskrelay.app.api;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.app.TaskRelayApplication;
import io.github.shikharsinha7.taskrelay.app.TestDatabaseConfiguration;
import io.github.shikharsinha7.taskrelay.app.api.ApiClient.Answer;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import java.net.http.HttpRequest.BodyPublishers;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import tools.jackson.databind.json.JsonMapper;

/** Who gets in, and who doesn't. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "taskrelay.api.token=" + ApiClient.TOKEN)
@Import(TestDatabaseConfiguration.class)
class TokenTest {

    private static final String JOB = "{\"type\": \"effect\"}";

    @LocalServerPort
    int port;

    @Autowired
    JdbcClient jdbc;

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"", "Bearer", "Bearer ", "Bearer wrong", "Bearer " + ApiClient.TOKEN + "x", "Basic " + ApiClient.TOKEN,
            "Digest " + ApiClient.TOKEN, ApiClient.TOKEN})
    void withoutTheRightTokenNobodyGetsIn(String authorization) throws Exception {
        ApiClient api = new ApiClient(port);
        var request = api.anonymous("/v1/jobs").header("Content-Type", "application/json").POST(BodyPublishers.ofString(JOB));
        if (authorization != null) {
            request.header("Authorization", authorization);
        }

        long before = jobs();

        Answer answer = api.send(request);

        assertThat(answer.status()).isEqualTo(401);
        assertThat(answer.headers().firstValue("WWW-Authenticate")).hasValue("Bearer");
        assertThat(jobs()).isEqualTo(before);
    }

    /** So a stranger can't find out which ones there are. */
    @ParameterizedTest
    @ValueSource(strings = {"/v1/jobs", "/v1/jobs/1", "/v1/queues", "/v1/queues/default/pause", "/v1/queues/default/replay-dead", "/v1/nothing", "/v1"})
    void everyPathNeedsTheTokenEvenOneThatDoesNotExist(String path) throws Exception {
        ApiClient api = new ApiClient(port);

        assertThat(api.send(api.anonymous(path)).status()).isEqualTo(401);
    }

    /** Other ways to write the same path. Whoever looks at the path has to see the same one that Spring sees. */
    @ParameterizedTest
    @ValueSource(strings = {"/v1/jobs", "//v1/jobs", "/v1//jobs", "/v1;a=b/jobs", "/v1/jobs;a=b", "/%76%31/jobs", "/./v1/jobs",
            "/actuator/../v1/jobs", "/actuator/health/../../v1/jobs", "/V1/jobs", "/v1/jobs/", "/v1/nothing"})
    void noOtherSpellingOfThePathGetsAroundIt(String path) throws Exception {
        ApiClient api = new ApiClient(port);
        long before = jobs();

        Answer answer = api.send(api.anonymous(path).header("Content-Type", "application/json").POST(BodyPublishers.ofString(JOB)));

        assertThat(answer.status()).isIn(400, 401, 404);
        assertThat(jobs()).isEqualTo(before);
    }

    @Test
    void theHealthCheckNeedsNone() throws Exception {
        ApiClient api = new ApiClient(port);

        assertThat(api.send(api.anonymous("/actuator/health")).status()).isEqualTo(200);
    }

    /** Not even with an empty one. A forgotten setting must not open the API to everybody. */
    @ParameterizedTest
    @ValueSource(strings = {"", " "})
    void ifNoneIsConfiguredNobodyGetsIn(String token) throws Exception {
        TestDatabase database = TestDatabase.createEmpty();
        try (ConfigurableApplicationContext app = new SpringApplicationBuilder(TaskRelayApplication.class).run("--server.port=0",
                "--taskrelay.api.token=" + token, "--spring.datasource.url=" + database.url(),
                "--spring.datasource.username=" + database.username(), "--spring.datasource.password=" + database.password())) {
            ApiClient api = new ApiClient(app.getEnvironment().getRequiredProperty("local.server.port", Integer.class));

            for (String authorization : new String[] {"Bearer", "Bearer ", "Bearer null", "Bearer " + ApiClient.TOKEN}) {
                assertThat(api.send(api.anonymous("/v1/jobs").header("Authorization", authorization)).status()).isEqualTo(401);
            }
            assertThat(api.send(api.anonymous("/actuator/health")).status()).isEqualTo(200);
        }
    }

    /** Tomcat cuts the space off such a header. This is for a server that doesn't. */
    @Test
    void anEmptyTokenDoesNotMatchAnEmptyOne() throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/v1/jobs");
        request.addHeader("Authorization", "Bearer ");
        MockHttpServletResponse response = new MockHttpServletResponse();

        new TokenFilter("", new JsonMapper()).doFilter(request, response, new MockFilterChain());

        assertThat(response.getStatus()).isEqualTo(401);
    }

    private long jobs() {
        return jdbc.sql("SELECT count(*) FROM jobs").query(Long.class).single();
    }
}
