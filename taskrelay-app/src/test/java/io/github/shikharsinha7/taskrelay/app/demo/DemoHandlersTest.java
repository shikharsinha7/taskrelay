package io.github.shikharsinha7.taskrelay.app.demo;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.shikharsinha7.taskrelay.JobClient;
import io.github.shikharsinha7.taskrelay.JobContext;
import io.github.shikharsinha7.taskrelay.JobHandler;
import io.github.shikharsinha7.taskrelay.JobSpec;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.worker.Worker;
import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.jdbc.core.simple.JdbcClient;

/** The three kinds of handler, each with its table, on a database with both migrations. */
class DemoHandlersTest {

    private static DataSource dataSource;
    private static JdbcClient jdbc;

    @BeforeAll
    static void migrate() {
        dataSource = TestDatabase.createMigrated().dataSource();
        jdbc = JdbcClient.create(dataSource);
    }

    @ParameterizedTest
    @CsvSource({"effect, effects_txn", "effect_plain, effects_plain", "effect_idempotent, effects_idem"})
    void eachHandlerDoesItsWorkOncePerJob(String type, String table) throws Exception {
        long id = new JobClient(dataSource).enqueue(JobSpec.of(type).build()).jobId();

        try (Worker _ = Worker.on(dataSource)
                .transactionalHandler(EffectHandler.TYPE, new EffectHandler())
                .handler(PlainEffectHandler.TYPE, new PlainEffectHandler(dataSource))
                .handler(IdempotentEffectHandler.TYPE, new IdempotentEffectHandler(dataSource))
                .start()) {
            await().untilAsserted(() -> assertThat(jdbc.sql("SELECT status FROM jobs WHERE id = ?").param(id)
                    .query(String.class).single()).isEqualTo("succeeded"));
        }

        assertThat(effects(table, id)).isEqualTo(1);
    }

    /** What happens to each when a job runs a second time. That is the difference between the two. */
    @Test
    void doingItTwiceShowsWithThePlainHandlerAndNotWithTheIdempotentOne() throws Exception {
        JobContext job = new SomeJob(4711);
        for (JobHandler handler : List.of(new PlainEffectHandler(dataSource), new IdempotentEffectHandler(dataSource))) {
            handler.handle(job);
            handler.handle(job);
        }

        assertThat(effects("effects_plain", job.jobId())).isEqualTo(2);
        assertThat(effects("effects_idem", job.jobId())).isEqualTo(1);
    }

    /** The chaos run asks for this, so that a kill lands between the work and its completion. */
    @Test
    void theRestOfTheWorkTakesAsLongAsThePayloadSays() throws Exception {
        long id = new JobClient(dataSource).enqueue(JobSpec.of("effect").payload("{\"work_ms\": 700}").build()).jobId();

        try (Worker _ = new DemoHandlers(dataSource).registerWith(Worker.on(dataSource)).start()) {
            await().untilAsserted(() -> assertThat(jdbc.sql("SELECT status FROM jobs WHERE id = ?").param(id)
                    .query(String.class).single()).isEqualTo("succeeded"));
        }

        assertThat(jdbc.sql("SELECT extract(epoch FROM finished_at - started_at) FROM jobs WHERE id = ?").param(id)
                .query(Double.class).single()).isGreaterThanOrEqualTo(0.7);
    }

    private static long effects(String table, long jobId) {
        return jdbc.sql("SELECT count(*) FROM " + table + " WHERE job_id = ?").param(jobId).query(Long.class).single();
    }

    private record SomeJob(long jobId) implements JobContext {

        @Override
        public String type() {
            return "test";
        }

        @Override
        public String payload() {
            return "{}";
        }

        @Override
        public int attempt() {
            return 1;
        }

        @Override
        public int maxAttempts() {
            return 20;
        }

        @Override
        public boolean isLeaseLost() {
            return false;
        }
    }
}
