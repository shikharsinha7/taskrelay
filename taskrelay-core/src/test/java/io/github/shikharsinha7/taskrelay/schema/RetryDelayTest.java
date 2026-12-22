package io.github.shikharsinha7.taskrelay.schema;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.support.Row;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.support.TestQueue;
import java.sql.SQLException;
import org.assertj.core.data.Offset;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** T-INV-9: the wait after failed attempt a is random between 2^(a-1) and 2^a seconds, and stops growing at a = 12. */
class RetryDelayTest {

    private static TestDatabase database;

    @AutoClose
    private TestQueue queue;

    @BeforeAll
    static void migrate() {
        database = TestDatabase.createMigrated();
    }

    @BeforeEach
    void newQueue() throws SQLException {
        queue = TestQueue.create(database);
    }

    /** 5,000 attempts: 2^5000 would overflow and fail the statement, so the exponent itself has to be capped. */
    @ParameterizedTest(name = "attempt {0}: {1} to {2} s")
    @CsvSource({"1, 1, 2", "2, 2, 4", "3, 4, 8", "5, 16, 32", "11, 1024, 2048", "12, 2048, 4096", "20, 2048, 4096",
            "5000, 2048, 4096"})
    void theDelayIsRandomWithinItsWindow(int attempts, double shortest, double longest) throws SQLException {
        Row drawn = queue.row("""
                SELECT min(seconds) AS lowest, max(seconds) AS highest, avg(seconds) AS mean
                FROM (SELECT EXTRACT(EPOCH FROM retry_delay(?))::float8 AS seconds FROM generate_series(1, 2000)) draws
                """, attempts);
        double lowest = (Double) drawn.get("lowest");
        double highest = (Double) drawn.get("highest");
        double width = longest - shortest;

        assertThat(lowest).isGreaterThanOrEqualTo(shortest);
        assertThat(highest).isLessThanOrEqualTo(longest);
        // Without jitter, or with less of it, 2,000 draws would not reach both ends of the window.
        assertThat(lowest).isLessThan(shortest + 0.05 * width);
        assertThat(highest).isGreaterThan(longest - 0.05 * width);
        assertThat((Double) drawn.get("mean")).isCloseTo(shortest + width / 2, Offset.offset(0.05 * width));
    }
}
