package io.github.shikharsinha7.taskrelay.app.api;

import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty;

/**
 * The API is not there in a process that runs jobs. That one has exactly as many database connections as its handlers, its
 * poller, its heartbeater and its reaper need. Enough HTTP requests at once would take them all, the heartbeats would wait, and
 * healthy jobs would be taken away.
 */
@Retention(RetentionPolicy.RUNTIME)
@ConditionalOnBooleanProperty(name = "taskrelay.worker.enabled", havingValue = false)
@interface OnlyWithoutAWorker {
}
