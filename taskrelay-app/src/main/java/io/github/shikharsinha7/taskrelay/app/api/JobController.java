package io.github.shikharsinha7.taskrelay.app.api;

import static io.github.shikharsinha7.taskrelay.app.api.ErrorCode.INVALID_PRIORITY;
import static io.github.shikharsinha7.taskrelay.app.api.ErrorCode.INVALID_REQUEST;
import static io.github.shikharsinha7.taskrelay.app.api.ErrorCode.UNKNOWN_JOB_TYPE;

import io.github.shikharsinha7.taskrelay.Enqueued;
import io.github.shikharsinha7.taskrelay.Job;
import io.github.shikharsinha7.taskrelay.JobClient;
import io.github.shikharsinha7.taskrelay.JobNotFoundException;
import io.github.shikharsinha7.taskrelay.JobReader;
import io.github.shikharsinha7.taskrelay.JobReader.Filter;
import io.github.shikharsinha7.taskrelay.JobReader.JobWithAttempts;
import io.github.shikharsinha7.taskrelay.JobSpec;
import io.github.shikharsinha7.taskrelay.PayloadTooLargeException;
import io.github.shikharsinha7.taskrelay.app.demo.DemoHandlers;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Set;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** Jobs over HTTP: put one in, look at one or many, cancel one that waits, replay one that is dead. */
@RestController
@OnlyWithoutAWorker
@RequestMapping("/v1/jobs")
class JobController {

    private static final Set<String> FIELDS = Set.of("type", "queue", "payload", "priority", "run_at", "delay_seconds",
            "max_attempts", "dedupe_key", "serialization_key");
    private static final Set<String> STATUSES = Set.of("queued", "running", "succeeded", "dead", "cancelled");

    private final JobClient client;
    private final JobReader reader;
    private final DemoHandlers handlers;

    JobController(JobClient client, JobReader reader, DemoHandlers handlers) {
        this.client = client;
        this.reader = reader;
        this.handlers = handlers;
    }

    /** 201 for a new job, 200 for one that was there already: the same request sent again, or work that is pending anyway. */
    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<JobViews.Receipt> enqueue(InputStream body,
            @RequestHeader(name = "Idempotency-Key", required = false) String idempotencyKey) throws IOException, SQLException {
        JobSpec spec = specFrom(JsonBody.read(body, FIELDS), idempotencyKey);
        Enqueued enqueued;
        try {
            enqueued = client.enqueue(spec);
        } catch (IllegalArgumentException e) { // something in it that PostgreSQL can't store
            throw new ApiException(INVALID_REQUEST, e.getMessage());
        }
        JobViews.Receipt receipt = JobViews.receipt(find(enqueued.jobId()).job(), enqueued.deduplicated());
        return enqueued.deduplicated()
                ? ResponseEntity.ok(receipt)
                : ResponseEntity.created(URI.create("/v1/jobs/" + enqueued.jobId())).body(receipt);
    }

    private JobSpec specFrom(JsonBody body, String idempotencyKey) {
        String type = body.string("type");
        if (type == null) {
            throw new ApiException(INVALID_REQUEST, "type is missing: the name of the handler that runs the job");
        }
        if (!handlers.types().contains(type)) { // or the workers would claim it and give it back, over and over
            throw new ApiException(UNKNOWN_JOB_TYPE, "no handler for jobs of type \"" + type + "\"");
        }
        Integer priority = body.wholeNumber("priority");
        if (priority != null && Math.abs((long) priority) > JobSpec.MAX_PRIORITY) {
            throw new ApiException(INVALID_PRIORITY, "priority must be from -10 to 10, not " + priority);
        }
        String queue = body.string("queue");
        String payload = body.json("payload");
        Integer delay = body.wholeNumber("delay_seconds");
        JobSpec.Builder job = JobSpec.of(type)
                .priority(priority == null ? 0 : priority)
                .runAt(instant("run_at", body.string("run_at")))
                .delay(delay == null ? Duration.ZERO : Duration.ofSeconds(delay))
                .maxAttempts(body.wholeNumber("max_attempts"))
                .dedupeKey(body.string("dedupe_key"))
                .enqueueKey(idempotencyKey)
                .serializationKey(body.string("serialization_key"));
        if (queue != null) {
            job.queue(queue);
        }
        if (payload != null) {
            job.payload(payload);
        }
        try {
            return job.build();
        } catch (PayloadTooLargeException e) {
            throw e;
        } catch (IllegalArgumentException e) { // every other limit of a JobSpec
            throw new ApiException(INVALID_REQUEST, e.getMessage().replace("enqueue key", "Idempotency-Key"));
        }
    }

    private static Instant instant(String field, String text) {
        try {
            return text == null ? null : OffsetDateTime.parse(text).toInstant();
        } catch (DateTimeParseException e) {
            throw new ApiException(INVALID_REQUEST, field + " must be a time with its offset, such as 2027-01-12T09:00:00Z");
        }
    }

    @GetMapping("/{id}")
    JobViews.Detail get(@PathVariable long id) throws SQLException {
        return JobViews.detail(find(id));
    }

    @GetMapping
    JobViews.Page list(@RequestParam(required = false) String queue, @RequestParam(required = false) String status,
            @RequestParam(required = false) String type, @RequestParam(name = "after_id", defaultValue = "0") long afterId,
            @RequestParam(defaultValue = "50") int limit, HttpServletRequest request) throws SQLException {
        Parameters.allow(request, Set.of("queue", "status", "type", "after_id", "limit"));
        if (status != null && !STATUSES.contains(status)) {
            throw new ApiException(INVALID_REQUEST, "status must be queued, running, succeeded, dead or cancelled");
        }
        Filter filter;
        try {
            filter = new Filter(queue, status, type, afterId, limit);
        } catch (IllegalArgumentException e) {
            throw new ApiException(INVALID_REQUEST, e.getMessage());
        }
        List<Job> jobs = reader.list(filter);
        return JobViews.page(jobs, limit);
    }

    @PostMapping("/{id}/cancel")
    JobViews.Summary cancel(@PathVariable long id) throws SQLException {
        client.cancel(id);
        return JobViews.summary(find(id).job());
    }

    @PostMapping("/{id}/replay")
    JobViews.Summary replay(@PathVariable long id) throws SQLException {
        client.replay(id);
        return JobViews.summary(find(id).job());
    }

    private JobWithAttempts find(long id) throws SQLException {
        return reader.find(id).orElseThrow(() -> new JobNotFoundException(id));
    }
}
