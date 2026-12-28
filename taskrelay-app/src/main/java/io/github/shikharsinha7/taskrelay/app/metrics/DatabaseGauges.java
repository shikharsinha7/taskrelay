package io.github.shikharsinha7.taskrelay.app.metrics;

import io.github.shikharsinha7.taskrelay.background.Loop;
import io.github.shikharsinha7.taskrelay.background.Purge.Kept;
import io.github.shikharsinha7.taskrelay.metrics.QueueStats;
import io.github.shikharsinha7.taskrelay.metrics.QueueStats.QueueNumbers;
import io.github.shikharsinha7.taskrelay.metrics.QueueStats.TableNumbers;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.MultiGauge;
import io.micrometer.core.instrument.MultiGauge.Row;
import io.micrometer.core.instrument.Tags;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.ToDoubleFunction;
import javax.sql.DataSource;

/**
 * What the database says about the whole queue, for Prometheus. A loop asks every few seconds, and a scrape only reads what it has found. So a scrape
 * never waits for the database and never takes a connection.
 *
 * <p>The numbers are the same whoever asks. That's why the workers don't report them, only the API's process does: two processes would be one too many
 * for everybody who adds them up.
 *
 * <p>If the database can't be asked for three intervals, there are no numbers (NaN). The last ones may be wrong by then, and a flat line would say that
 * all is well.
 */
final class DatabaseGauges implements AutoCloseable {

    private static final String SAME_FOR_ALL = ". It's about the whole database: use max, not sum";

    private final DataSource dataSource;
    private final Duration every;
    private final MultiGauge depth;
    private final MultiGauge paused;
    private final MultiGauge oldestReady;
    private final MultiGauge oldestRunning;
    private final MultiGauge expired;
    private final MultiGauge tableSizes;
    private final MultiGauge deadRows;
    private final Loop loop;

    private volatile Look latest;

    /** @param queues by the value of the label. All that are too many for it are one, called "other" */
    private record Look(QueueStats stats, Map<String, QueueNumbers> queues, long at) {
    }

    /** @param kept what the purge of this process couldn't delete, or null if there is no purge */
    DatabaseGauges(MeterRegistry registry, DataSource dataSource, Duration every, Supplier<Kept> kept) {
        this.dataSource = dataSource;
        this.every = every;
        depth = many(registry, "taskrelay.queue.depth", "Jobs that are queued, running or dead", null);
        paused = many(registry, "taskrelay.queue.paused", "1 if the queue is paused", null);
        oldestReady = many(registry, "taskrelay.oldest.ready.age", "How long the job that has been ready for the longest time has been waiting."
                + " 0 if none is ready or the queue is paused", "seconds");
        oldestRunning = many(registry, "taskrelay.oldest.running.age", "How long the job that has been running for the longest time has been", "seconds");
        expired = many(registry, "taskrelay.expired.running.jobs", "Jobs whose lease is over and that no reaper has taken back yet", null);
        tableSizes = many(registry, "taskrelay.table.size", "With its indexes", "bytes");
        deadRows = many(registry, "taskrelay.table.dead.rows", "Old versions of rows that vacuum hasn't cleaned up yet, estimated", null);
        one(registry, "taskrelay.workers.alive", "Workers that take jobs. One that was killed still counts for half a minute", null, QueueStats::workersAlive);
        one(registry, "taskrelay.schedules.behind", "Cron schedules that have been due for more than half a minute", null, QueueStats::schedulesBehind);
        one(registry, "taskrelay.oldest.transaction.age", "How long the oldest open transaction has been open", "seconds",
                stats -> seconds(stats.oldestTransaction()));
        if (kept != null) {
            Gauge.builder("taskrelay.purge.kept.jobs", kept, now -> now.get().inUse()).tag("reason", "in_use").description("Old jobs that can't be deleted"
                    + SAME_FOR_ALL).strongReference(true).register(registry);
            Gauge.builder("taskrelay.purge.kept.jobs", kept, now -> now.get().refused()).tag("reason", "refused").description("Old jobs that can't be deleted"
                    + SAME_FOR_ALL).strongReference(true).register(registry);
        }
        loop = Loop.start("database-gauges", this::look);
    }

    private Duration look() throws SQLException {
        QueueStats stats = QueueStats.read(dataSource);
        latest = new Look(stats, byLabel(stats.queues()), System.nanoTime());
        List<String> queues = List.copyOf(latest.queues().keySet());
        depth.register(queues.stream().flatMap(queue -> List.of(row(queue, "queued", QueueNumbers::queued), row(queue, "running", QueueNumbers::running),
                row(queue, "dead", QueueNumbers::dead)).stream()).toList());
        paused.register(rows(queues, numbers -> numbers.paused() ? 1 : 0));
        oldestReady.register(rows(queues, numbers -> seconds(numbers.oldestReady())));
        oldestRunning.register(rows(queues, numbers -> seconds(numbers.oldestRunning())));
        expired.register(rows(queues, QueueNumbers::expired));
        tableSizes.register(tableRows(stats, TableNumbers::bytes));
        deadRows.register(tableRows(stats, TableNumbers::deadRows));
        return every;
    }

    /** The first ones by name keep theirs. Which ones those are doesn't change from one look to the next. */
    private static Map<String, QueueNumbers> byLabel(List<QueueNumbers> queues) {
        Map<String, QueueNumbers> result = new TreeMap<>();
        for (int i = 0; i < queues.size(); i++) {
            QueueNumbers numbers = queues.get(i);
            result.merge(i < QueueMetrics.MOST_QUEUES ? numbers.queue() : Label.OTHER, numbers, DatabaseGauges::together);
        }
        return result;
    }

    private static QueueNumbers together(QueueNumbers a, QueueNumbers b) {
        return new QueueNumbers(Label.OTHER, a.paused() || b.paused(), a.queued() + b.queued(), a.running() + b.running(), a.dead() + b.dead(),
                longer(a.oldestReady(), b.oldestReady()), a.expired() + b.expired(), longer(a.oldestRunning(), b.oldestRunning()));
    }

    private static Duration longer(Duration a, Duration b) {
        return a.compareTo(b) > 0 ? a : b;
    }

    // The rows stay the same as long as the queues do. Each looks up its value when it's asked, so a scrape never meets half of a new look.

    private Row<?> row(String queue, String status, ToDoubleFunction<QueueNumbers> value) {
        return Row.of(Tags.of("queue", queue, "status", status), this, gauges -> gauges.ofQueue(queue, value));
    }

    private List<Row<?>> rows(List<String> queues, ToDoubleFunction<QueueNumbers> value) {
        return queues.stream().<Row<?>>map(queue -> Row.of(Tags.of("queue", queue), this, gauges -> gauges.ofQueue(queue, value))).toList();
    }

    private List<Row<?>> tableRows(QueueStats stats, ToDoubleFunction<TableNumbers> value) {
        return stats.tables().stream().<Row<?>>map(table -> Row.of(Tags.of("table", table.table()), this, gauges -> gauges.now(look -> look.stats().tables()
                .stream().filter(now -> now.table().equals(table.table())).mapToDouble(value).findFirst().orElse(Double.NaN)))).toList();
    }

    private double ofQueue(String queue, ToDoubleFunction<QueueNumbers> value) {
        return now(look -> look.queues().containsKey(queue) ? value.applyAsDouble(look.queues().get(queue)) : Double.NaN);
    }

    /** NaN if the last look is so old that the next ones must have failed or be stuck. One that fails between two good ones is no reason for a gap. */
    private double now(Function<Look, Double> value) {
        Look look = latest;
        return look == null || System.nanoTime() - look.at() > every.multipliedBy(3).toNanos() ? Double.NaN : value.apply(look);
    }

    private static MultiGauge many(MeterRegistry registry, String name, String description, String unit) {
        return MultiGauge.builder(name).description(description + SAME_FOR_ALL).baseUnit(unit).register(registry);
    }

    private void one(MeterRegistry registry, String name, String description, String unit, ToDoubleFunction<QueueStats> value) {
        Gauge.builder(name, this, gauges -> gauges.now(look -> value.applyAsDouble(look.stats()))).description(description + SAME_FOR_ALL).baseUnit(unit)
                .register(registry);
    }

    private static double seconds(Duration time) {
        return time.toNanos() / 1e9;
    }

    @Override
    public void close() {
        loop.close();
    }
}
