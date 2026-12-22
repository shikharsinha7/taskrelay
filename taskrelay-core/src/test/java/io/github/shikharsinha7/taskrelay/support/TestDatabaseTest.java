package io.github.shikharsinha7.taskrelay.support;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.SQLException;
import org.junit.jupiter.api.Test;

/** The scaffold works: the core reaches a real PostgreSQL 16 with plain JDBC, and tests can't see each other's data. */
class TestDatabaseTest {

    @Test
    void itIsPostgres16() throws SQLException {
        try (Connection connection = TestDatabase.createEmpty().connect()) {
            assertThat(connection.getMetaData().getDatabaseMajorVersion()).isEqualTo(16);
        }
    }

    @Test
    void eachDatabaseIsSeparate() throws SQLException {
        try (Connection first = TestDatabase.createEmpty().connect();
                Connection second = TestDatabase.createEmpty().connect()) {
            first.createStatement().execute("CREATE TABLE only_here (id INT)");

            assertThat(hasTable(first, "only_here")).isTrue();
            assertThat(hasTable(second, "only_here")).isFalse();
        }
    }

    private static boolean hasTable(Connection connection, String table) throws SQLException {
        try (var tables = connection.getMetaData().getTables(null, "public", table, null)) {
            return tables.next();
        }
    }
}
