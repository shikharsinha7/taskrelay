package io.github.shikharsinha7.taskrelay.app.demo;

import io.github.shikharsinha7.taskrelay.JobContext;
import tools.jackson.databind.json.JsonMapper;

/**
 * What a demo handler still has to do after its INSERT: nothing, or {@code {"work_ms": 20}} in the payload. A worker killed in
 * that time has done the work and told nobody, which is the moment that separates the three kinds of handler.
 */
final class RestOfTheWork {

    private static final JsonMapper JSON = new JsonMapper();

    private RestOfTheWork() {
    }

    static void of(JobContext job) throws InterruptedException {
        Thread.sleep(JSON.readTree(job.payload()).path("work_ms").asInt(0));
    }
}
