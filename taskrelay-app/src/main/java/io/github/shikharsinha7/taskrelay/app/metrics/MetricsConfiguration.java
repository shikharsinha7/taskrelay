package io.github.shikharsinha7.taskrelay.app.metrics;

import io.github.shikharsinha7.taskrelay.app.QueueProperties;
import io.github.shikharsinha7.taskrelay.app.demo.DemoHandlers;
import io.github.shikharsinha7.taskrelay.background.Purge;
import io.github.shikharsinha7.taskrelay.metrics.QueueEvents;
import io.github.shikharsinha7.taskrelay.worker.Worker;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import javax.sql.DataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty;
import org.springframework.boot.sql.init.dependency.DependsOnDatabaseInitialization;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Who measures what. Every process counts what happens in it. A worker also says how busy it is. What only the database knows is reported by the processes
 * without a worker: there it can't take a connection away from the heartbeats, and it's there once and not once per worker.
 */
@Configuration(proxyBeanMethods = false)
class MetricsConfiguration {

    @Bean
    QueueEvents queueMetrics(MeterRegistry registry, DemoHandlers handlers, QueueProperties properties) {
        return new QueueMetrics(registry, handlers.types(), properties.worker().queues(), properties.worker().enabled());
    }

    @Bean
    @ConditionalOnBooleanProperty("taskrelay.worker.enabled")
    MeterBinder workerGauges(Worker worker) {
        return registry -> {
            Gauge.builder("taskrelay.slots", worker, Worker::slots).description("How many jobs this worker can run at the same time").register(registry);
            Gauge.builder("taskrelay.slots.busy", worker, Worker::busySlots).description("How many it's running, stuck ones included").register(registry);
            Gauge.builder("taskrelay.slots.stuck", worker, Worker::stuckHandlers)
                    .description("Slots that are lost, because their handlers don't stop when they are told to").register(registry);
        };
    }

    @Bean
    @DependsOnDatabaseInitialization
    @ConditionalOnBooleanProperty(name = "taskrelay.worker.enabled", havingValue = false)
    DatabaseGauges databaseGauges(MeterRegistry registry, DataSource dataSource, QueueProperties properties, ObjectProvider<Purge> purge) {
        Purge ours = purge.getIfAvailable();
        return new DatabaseGauges(registry, dataSource, properties.metrics().every(), ours == null ? null : ours::kept);
    }
}
