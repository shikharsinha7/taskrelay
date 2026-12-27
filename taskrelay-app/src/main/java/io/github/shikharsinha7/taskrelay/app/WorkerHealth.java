package io.github.shikharsinha7.taskrelay.app;

import io.github.shikharsinha7.taskrelay.worker.Worker;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;

/**
 * DOWN when every slot of the worker is held by a handler that was told to stop and doesn't. Such a process answers, renews nothing and claims
 * nothing, for ever. Java can't end a thread, but whoever watches /actuator/health can end the process.
 *
 * <p>As long as one slot works, the process is worth keeping: ending it would also interrupt the jobs that are fine.
 */
record WorkerHealth(Worker worker) implements HealthIndicator {

    @Override
    public Health health() {
        return of(worker.slots(), worker.stuckHandlers());
    }

    static Health of(int slots, int stuck) {
        return (stuck < slots ? Health.up() : Health.down()).withDetail("slots", slots).withDetail("stuck", stuck).build();
    }
}
