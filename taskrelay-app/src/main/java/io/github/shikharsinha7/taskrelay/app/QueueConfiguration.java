package io.github.shikharsinha7.taskrelay.app;

import com.zaxxer.hikari.HikariDataSource;
import io.github.shikharsinha7.taskrelay.app.demo.EffectHandler;
import io.github.shikharsinha7.taskrelay.app.demo.IdempotentEffectHandler;
import io.github.shikharsinha7.taskrelay.app.demo.PlainEffectHandler;
import io.github.shikharsinha7.taskrelay.app.demo.SlowEffectHandler;
import io.github.shikharsinha7.taskrelay.background.Reaper;
import io.github.shikharsinha7.taskrelay.worker.Worker;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.sql.init.dependency.DependsOnDatabaseInitialization;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * The role of this process. With {@code taskrelay.worker.enabled} it runs jobs, otherwise it only answers HTTP. Both take
 * back the jobs of workers that went silent. When the process is asked to stop (SIGTERM), Spring closes the worker, and that
 * happens before it closes the connection pool, which the worker needs to give unfinished jobs back.
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(QueueProperties.class)
class QueueConfiguration {

    /** Connections a worker needs besides one per slot: the poller, the heartbeater, the reaper and the cron scheduler. */
    private static final int OTHER_CONNECTIONS = 4;

    @Bean
    @DependsOnDatabaseInitialization // the tables have to be there, and Flyway creates them
    @ConditionalOnBooleanProperty("taskrelay.worker.enabled")
    Worker worker(HikariDataSource pool, QueueProperties properties) {
        QueueProperties.WorkerProperties settings = properties.worker();
        if (pool.getMaximumPoolSize() < settings.slots() + OTHER_CONNECTIONS) {
            throw new IllegalStateException("a worker with " + settings.slots() + " slots needs a pool of "
                    + (settings.slots() + OTHER_CONNECTIONS) + " connections, and spring.datasource.hikari.maximum-pool-size is "
                    + pool.getMaximumPoolSize());
        }
        return Worker.on(pool)
                .queues(settings.queues().toArray(String[]::new))
                .slots(settings.slots())
                .reapEvery(properties.reapEvery())
                .shutdownGrace(settings.shutdownGrace())
                .transactionalHandler(EffectHandler.TYPE, new EffectHandler())
                .handler(PlainEffectHandler.TYPE, new PlainEffectHandler(pool))
                .handler(IdempotentEffectHandler.TYPE, new IdempotentEffectHandler(pool))
                .transactionalHandler(SlowEffectHandler.TYPE, new SlowEffectHandler())
                .start();
    }

    @Bean
    @DependsOnDatabaseInitialization
    @ConditionalOnBooleanProperty(name = "taskrelay.worker.enabled", havingValue = false)
    Reaper reaper(HikariDataSource pool, QueueProperties properties) {
        return Reaper.start(pool, properties.reapEvery());
    }
}
