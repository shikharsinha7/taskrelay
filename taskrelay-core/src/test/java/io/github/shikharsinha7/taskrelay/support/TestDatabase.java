package io.github.shikharsinha7.taskrelay.support;

import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.Container;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * A new database on a real PostgreSQL 16. All tests of one JVM share a single container, started by the first call;
 * each caller gets a database of its own inside it. Separate databases matter here because the invariant
 * queries read whole tables, so another test's jobs would show up in them.
 *
 * <p>taskrelay-app's tests use this class too, through the core's test-jar.
 */
public record TestDatabase(String url, String username, String password) {

    /** Same tag as docker-compose.yml, so tests and the local stack run the same server. */
    public static final String POSTGRES_IMAGE = "postgres:16.16";

    private static final AtomicInteger NEXT = new AtomicInteger(1);

    public static TestDatabase createEmpty() {
        PostgreSQLContainer server = Server.CONTAINER;
        String name = "test_" + NEXT.getAndIncrement();
        try (var connection = DriverManager.getConnection(
                        server.getJdbcUrl(), server.getUsername(), server.getPassword());
                var statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE " + name);
        } catch (SQLException e) {
            throw new IllegalStateException("could not create database " + name, e);
        }
        String url = "jdbc:postgresql://" + server.getHost() + ":" + server.getFirstMappedPort() + "/" + name;
        return new TestDatabase(url, server.getUsername(), server.getPassword());
    }

    /** A new database with the core's tables in it. */
    public static TestDatabase createMigrated() {
        TestDatabase database = createEmpty();
        database.flyway().migrate();
        return database;
    }

    /** Flyway with its defaults: the migrations in db/migration on the classpath. */
    public Flyway flyway() {
        return Flyway.configure().dataSource(url, username, password).load();
    }

    /** For code that wants a DataSource. No pool: every getConnection() opens a new connection. */
    public DataSource dataSource() {
        PGSimpleDataSource dataSource = new PGSimpleDataSource();
        dataSource.setUrl(url);
        dataSource.setUser(username);
        dataSource.setPassword(password);
        return dataSource;
    }

    /** Always this one connection, for a test that has to know which session the code under test uses. */
    public DataSource dataSource(Connection connection) {
        return new PGSimpleDataSource() {
            @Override
            public Connection getConnection() {
                return connection;
            }
        };
    }

    /** Runs a script the way an operator would: psql -At, with nothing but rows on standard output. */
    public Container.ExecResult psql(String script) throws IOException, InterruptedException {
        String name = url.substring(url.lastIndexOf('/') + 1);
        String file = "/tmp/" + name + ".sql";
        Server.CONTAINER.copyFileToContainer(Transferable.of(script), file);
        return Server.CONTAINER.execInContainer("psql", "-U", username, "-d", name, "-At", "-f", file);
    }

    public Connection connect() throws SQLException {
        return DriverManager.getConnection(url, username, password);
    }

    /** Started when first used. Nothing stops it: Testcontainers removes the container when the JVM ends. */
    private static final class Server {

        static final PostgreSQLContainer CONTAINER = new PostgreSQLContainer(DockerImageName.parse(POSTGRES_IMAGE))
                // fsync off only because test data is thrown away. client_connection_check_interval: see docker-compose.yml
                .withCommand("postgres", "-c", "fsync=off", "-c", "deadlock_timeout=200ms", "-c", "max_connections=200",
                        "-c", "client_connection_check_interval=1s");

        static {
            CONTAINER.start();
        }
    }
}
