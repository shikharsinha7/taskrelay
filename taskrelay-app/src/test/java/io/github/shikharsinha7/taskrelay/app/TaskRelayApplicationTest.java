package io.github.shikharsinha7.taskrelay.app;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

/** The app starts against a real PostgreSQL 16, Flyway applies the core's migration, and health answers UP. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(TestDatabaseConfiguration.class)
class TaskRelayApplicationTest {

    @LocalServerPort
    int port;

    @Autowired
    JdbcClient jdbc;

    @Autowired
    Flyway flyway;

    @Test
    void connectsToItsOwnDatabaseOnPostgres16() {
        int version = jdbc.sql("SELECT current_setting('server_version_num')::int").query(Integer.class).single();
        String database = jdbc.sql("SELECT current_database()").query(String.class).single();

        assertThat(version / 10_000).isEqualTo(16);
        assertThat(database).startsWith("test_");
    }

    @Test
    void flywayAppliesTheMigrationThatComesWithTheCore() {
        assertThat(flyway.info().applied())
                .extracting(migration -> migration.getVersion().getVersion())
                .containsExactly("1");
        assertThat(jdbc.sql("SELECT count(*) FROM jobs").query(Long.class).single()).isZero();
    }

    @Test
    void healthEndpointIsUp() throws Exception {
        HttpResponse<String> response;
        try (HttpClient client = HttpClient.newHttpClient()) {
            var request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/actuator/health")).build();
            response = client.send(request, HttpResponse.BodyHandlers.ofString());
        }

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("\"status\":\"UP\"");
    }
}
