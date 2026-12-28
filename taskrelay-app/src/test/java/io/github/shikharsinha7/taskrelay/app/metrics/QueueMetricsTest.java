package io.github.shikharsinha7.taskrelay.app.metrics;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.shikharsinha7.taskrelay.metrics.QueueEvents.Outcome;
import io.github.shikharsinha7.taskrelay.metrics.QueueEvents.Write;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** Names and numbers, without Prometheus and without a database. */
class QueueMetricsTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final QueueMetrics metrics = new QueueMetrics(registry, List.of("mail", "report"), List.of("default"), true);

    /** A client with a bug could enqueue every job with a type of its own, or into a queue of its own. */
    @Test
    void namesThatAreMadeUpDoNotMakeMoreAndMoreTimeSeries() {
        int before = meters().size();
        for (int i = 0; i < 1000; i++) {
            tellEverything("default", "type-" + i);
        }
        int withOther = meters().size();
        assertThat(withOther - before).as("\"other\", once for each metric with a type").isEqualTo(6);
        assertThat(registry.get("taskrelay.dead").tag("type", "other").counter().count()).isEqualTo(1000);

        for (int i = 0; i < 1000; i++) {
            tellEverything("queue-" + i, "mail");
        }

        assertThat(meters().stream().map(meter -> meter.getId().getTag("queue")).filter(queue -> queue != null).collect(Collectors.toSet()))
                .hasSize(QueueMetrics.MOST_QUEUES + 1).contains("default", "queue-0", "queue-98", "other").doesNotContain("queue-99");
        int full = meters().size();
        tellEverything("one-more", "one-more");
        tellEverything("and-another", "mail");
        assertThat(meters()).as("nothing can grow any more, but for \"other\" in both").hasSizeLessThanOrEqualTo(full + 6);
    }

    @Test
    void everyEventHasItsNumber() {
        assertThat(meters()).as("from the start, and at zero").isNotEmpty()
                .allSatisfy(meter -> assertThat(meter.measure()).allMatch(measurement -> measurement.getValue() == 0));

        metrics.claimTook(Duration.ofMillis(3));
        metrics.claimed("default", Duration.ofSeconds(90));
        metrics.attemptEnded("default", "mail", Outcome.SUCCEEDED, Duration.ofSeconds(2));
        metrics.attemptEnded("default", "mail", Outcome.RELEASED, Duration.ZERO);
        metrics.fenced(Write.COMPLETE);
        metrics.scheduleSkipped();
        metrics.purged(5000, 7, 1);

        assertThat(changed()).containsExactlyInAnyOrder("taskrelay.claim.duration{}", "taskrelay.jobs.claimed{queue=default}", "taskrelay.job.wait{queue=default}",
                "taskrelay.attempts{outcome=succeeded, queue=default, type=mail}", "taskrelay.attempts{outcome=released, queue=default, type=mail}",
                "taskrelay.job.duration{queue=default, type=mail}", "taskrelay.fenced{op=complete}", "taskrelay.schedule.runs{outcome=skipped}",
                "taskrelay.purged.rows{table=jobs}", "taskrelay.purged.rows{table=schedule_runs}", "taskrelay.purged.rows{table=workers}");
        assertThat(registry.get("taskrelay.job.duration").tag("type", "mail").timer().count()).as("a handler that never started took no time").isEqualTo(1);
        assertThat(registry.get("taskrelay.purged.rows").tag("table", "jobs").counter().count()).isEqualTo(5000);

        int before = meters().size();
        tellEverything("default", "report");
        assertThat(meters()).as("nothing appears later that wasn't there at the start").hasSize(before);
    }

    /** Without the buckets, which are meters of their own in this registry, and there are always as many of them as there are timers. */
    private List<Meter> meters() {
        return registry.getMeters().stream().filter(meter -> !meter.getId().getName().endsWith(".histogram")).toList();
    }

    private List<String> changed() {
        return meters().stream().filter(meter -> meter.measure().iterator().next().getValue() > 0).map(Meter::getId)
                .map(id -> id.getName() + id.getTags().stream().map(tag -> tag.getKey() + "=" + tag.getValue()).sorted()
                        .collect(Collectors.joining(", ", "{", "}"))).toList();
    }

    private void tellEverything(String queue, String type) {
        metrics.claimed(queue, Duration.ofSeconds(1));
        for (Outcome outcome : Outcome.values()) {
            metrics.attemptEnded(queue, type, outcome, Duration.ofSeconds(1));
        }
        metrics.died(queue, type);
        metrics.leaseExpired(queue, type);
        metrics.overLimit(queue, type);
        metrics.unknownType(queue, type);
        metrics.heartbeatFailed();
        metrics.scheduleRan();
        for (Write write : Write.values()) {
            metrics.fenced(write);
        }
    }
}
