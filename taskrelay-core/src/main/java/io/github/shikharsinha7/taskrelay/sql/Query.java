package io.github.shikharsinha7.taskrelay.sql;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * One run of a statement: set every parameter by name, then read its rows or count them. A name the statement doesn't
 * have, or one that was never set, is an error here rather than a puzzling one from the database.
 */
public final class Query {

    private final SqlStatement statement;
    private final Connection connection;
    private final Map<String, Object> values = new HashMap<>();
    private Duration limit = Duration.ZERO;

    Query(SqlStatement statement, Connection connection) {
        this.statement = statement;
        this.connection = connection;
    }

    /** null is a value too, but it has to be set: forgetting a parameter and meaning null are different things. */
    public Query set(String parameter, Object value) {
        if (!statement.parameters().contains(parameter)) {
            throw new IllegalArgumentException(statement.name() + " has no parameter :" + parameter);
        }
        // The driver takes java.time's OffsetDateTime but not Instant.
        values.put(parameter, value instanceof Instant instant ? instant.atOffset(ZoneOffset.UTC) : value);
        return this;
    }

    /** How long the statement may take before PostgreSQL is asked to cancel it, in whole seconds. Zero: no limit. */
    Query limit(Duration limit) {
        this.limit = limit;
        return this;
    }

    /** Every row the statement returns, from a SELECT or from RETURNING. */
    public <T> List<T> list(RowMapper<T> mapper) throws SQLException {
        try (PreparedStatement prepared = prepare(); ResultSet rows = prepared.executeQuery()) {
            List<T> result = new ArrayList<>();
            while (rows.next()) {
                result.add(mapper.map(rows));
            }
            return result;
        }
    }

    /** The first row, if there is one. "No row" is an answer in this queue: see statements.sql. */
    public <T> Optional<T> first(RowMapper<T> mapper) throws SQLException {
        return list(mapper).stream().findFirst();
    }

    /** For a statement without RETURNING: how many rows it changed. */
    public int update() throws SQLException {
        try (PreparedStatement prepared = prepare()) {
            return prepared.executeUpdate();
        }
    }

    private PreparedStatement prepare() throws SQLException {
        for (String parameter : statement.parameters()) {
            if (!values.containsKey(parameter)) {
                throw new IllegalStateException(statement.name() + " needs parameter :" + parameter);
            }
        }
        PreparedStatement prepared = connection.prepareStatement(statement.jdbcSql());
        try {
            prepared.setQueryTimeout(Math.toIntExact(limit.toSeconds()));
            int position = 1;
            for (String parameter : statement.parameters()) {
                prepared.setObject(position++, values.get(parameter));
            }
            return prepared;
        } catch (SQLException e) {
            prepared.close();
            throw e;
        }
    }

    /** Turns the current row into a value. It must not move the cursor. */
    @FunctionalInterface
    public interface RowMapper<T> {
        T map(ResultSet row) throws SQLException;
    }
}
