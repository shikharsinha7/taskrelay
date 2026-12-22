package io.github.shikharsinha7.taskrelay.support;

import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/** A result row that outlives its ResultSet, for assertions. Asking for a column it doesn't have is an error. */
public record Row(Map<String, Object> columns) {

    public static Row of(ResultSet rows) throws SQLException {
        ResultSetMetaData metadata = rows.getMetaData();
        Map<String, Object> columns = new LinkedHashMap<>();
        for (int i = 1; i <= metadata.getColumnCount(); i++) {
            columns.put(metadata.getColumnLabel(i), value(rows, metadata, i));
        }
        return new Row(columns);
    }

    private static Object value(ResultSet rows, ResultSetMetaData metadata, int column) throws SQLException {
        if (metadata.getColumnTypeName(column).equals("timestamptz")) {
            OffsetDateTime time = rows.getObject(column, OffsetDateTime.class);
            return time == null ? null : time.toInstant();
        }
        return rows.getObject(column);
    }

    public Object get(String column) {
        if (!columns.containsKey(column)) {
            throw new IllegalArgumentException("no column " + column + " in " + columns.keySet());
        }
        return columns.get(column);
    }

    public String text(String column) {
        return get(column) == null ? null : get(column).toString();
    }

    public long number(String column) {
        return ((Number) get(column)).longValue();
    }

    public Instant time(String column) {
        return (Instant) get(column);
    }

    public UUID uuid(String column) {
        return (UUID) get(column);
    }
}
