package io.github.shikharsinha7.taskrelay.app;

import com.zaxxer.hikari.HikariDataSource;
import io.github.shikharsinha7.taskrelay.app.demo.DemoHandlers;
import io.github.shikharsinha7.taskrelay.background.Purge;
import io.github.shikharsinha7.taskrelay.background.Reaper;
import io.github.shikharsinha7.taskrelay.metrics.QueueEvents;
import io.github.shikharsinha7.taskrelay.schedule.CronParser;
import io.github.shikharsinha7.taskrelay.schedule.Scheduler;
import io.github.shikharsinha7.taskrelay.worker.Worker;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.sql.init.dependency.DependsOnDatabaseInitialization;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * The role of this process. With {@code taskrelay.worker.enabled} it runs jobs, otherwise it answers the API. Both take
 * back the jobs of workers that went silent, both turn the due times of cron schedules into jobs, and both delete what is old. When the
 * process is asked to stop (SIGTERM), Spring closes the worker, and that happens before it closes the connection pool, which the worker needs to
 * give unfinished jobs back.
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(QueueProperties.class)
class QueueConfiguration {

    /** Connections a worker needs besides one per slot: the poller, the heartbeater, the reaper, its sign of life, the cron scheduler and the purge. */
    private static final int OTHER_CONNECTIONS = 6;

    @Bean
    DemoHandlers handlers(HikariDataSource pool) {
        return new DemoHandlers(pool);
    }

    @Bean
    @DependsOnDatabaseInitialization // the tables have to be there, and Flyway creates them
    @ConditionalOnBooleanProperty("taskrelay.worker.enabled")
    Worker worker(HikariDataSource pool, QueueProperties properties, DemoHandlers handlers, QueueEvents events) {
        QueueProperties.WorkerProperties settings = properties.worker();
        if (pool.getMaximumPoolSize() < settings.slots() + OTHER_CONNECTIONS) {
            throw new IllegalStateException("a worker with " + settings.slots() + " slots needs a pool of "
                    + (settings.slots() + OTHER_CONNECTIONS) + " connections, and spring.datasource.hikari.maximum-pool-size is "
                    + pool.getMaximumPoolSize());
        }
        return handlers.registerWith(Worker.on(pool))
                .queues(settings.queues().toArray(String[]::new))
                .slots(settings.slots())
                .reapEvery(properties.reapEvery())
                .shutdownGrace(settings.shutdownGrace())
                .events(events)
                .start();
    }

    /** "worker" in /actuator/health. */
    @Bean
    @ConditionalOnBooleanProperty("taskrelay.worker.enabled")
    WorkerHealth workerHealthIndicator(Worker worker) {
        return new WorkerHealth(worker);
    }

    @Bean
    @DependsOnDatabaseInitialization
    @ConditionalOnBooleanProperty(name = "taskrelay.worker.enabled", havingValue = false)
    Reaper reaper(HikariDataSource pool, QueueProperties properties, QueueEvents events) {
        return Reaper.start(pool, properties.reapEvery(), events);
    }

    @Bean
    CronParser cronParser() {
        return new SpringCron();
    }

    /** In every process, whatever its role. If all but one are down, that one still does it. */
    @Bean
    @DependsOnDatabaseInitialization
    Scheduler scheduler(HikariDataSource pool, CronParser cron, QueueEvents events) {
        return Scheduler.start(pool, cron, events);
    }

    /** In every process too. The first round begins at once. */
    @Bean
    @DependsOnDatabaseInitialization
    @ConditionalOnBooleanProperty("taskrelay.retention.enabled")
    Purge purge(HikariDataSource pool, QueueProperties properties, QueueEvents events) {
        QueueProperties.RetentionProperties settings = properties.retention();
        return Purge.start(pool, settings.keepJobs(), settings.keepRuns(), settings.every(), events);
    }
}
