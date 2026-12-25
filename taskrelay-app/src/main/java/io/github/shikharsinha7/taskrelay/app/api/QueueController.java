package io.github.shikharsinha7.taskrelay.app.api;

import static io.github.shikharsinha7.taskrelay.app.api.ErrorCode.INVALID_REQUEST;

import io.github.shikharsinha7.taskrelay.BulkReplay;
import io.github.shikharsinha7.taskrelay.JobClient;
import io.github.shikharsinha7.taskrelay.QueueAdmin;
import io.github.shikharsinha7.taskrelay.QueueNotFoundException;
import io.github.shikharsinha7.taskrelay.QueueSettings;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Set;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/** Whole queues over HTTP: look at them, create and change them, pause and resume them, and bring back what died in one. */
@RestController
@OnlyWithoutAWorker
@RequestMapping("/v1/queues")
class QueueController {

    private static final Set<String> SETTINGS = Set.of("max_attempts", "lease_seconds", "paused");

    private final QueueAdmin queues;
    private final JobClient client;

    QueueController(QueueAdmin queues, JobClient client) {
        this.queues = queues;
        this.client = client;
    }

    @GetMapping
    QueueViews.All list(HttpServletRequest request) throws SQLException {
        Parameters.allow(request, Set.of());
        return QueueViews.all(queues.list());
    }

    @GetMapping("/{name}")
    QueueViews.Detail get(@PathVariable String name, HttpServletRequest request) throws SQLException {
        Parameters.allow(request, Set.of());
        return find(name);
    }

    /** 201 for a new queue, 200 for one that was there already. What the body leaves out stays as it is, "paused" above all. */
    @PutMapping(path = "/{name}", consumes = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<QueueViews.Detail> put(@PathVariable String name, InputStream body, HttpServletRequest request)
            throws IOException, SQLException {
        Parameters.allow(request, Set.of());
        JsonBody settings = JsonBody.read(body, SETTINGS);
        Integer lease = settings.wholeNumber("lease_seconds");
        boolean created;
        try {
            created = queues.put(name, new QueueSettings(settings.wholeNumber("max_attempts"),
                    lease == null ? null : Duration.ofSeconds(lease), settings.trueOrFalse("paused")));
        } catch (IllegalArgumentException e) { // a setting out of its limits, or a name that a new queue can't have
            throw new ApiException(INVALID_REQUEST, e.getMessage());
        }
        return created ? ResponseEntity.created(URI.create("/v1/queues/" + name)).body(find(name)) : ResponseEntity.ok(find(name));
    }

    /** What this guarantees while workers are claiming is in {@link QueueAdmin#pause}. */
    @PostMapping("/{name}/pause")
    QueueViews.Detail pause(@PathVariable String name, HttpServletRequest request) throws SQLException {
        Parameters.allow(request, Set.of());
        queues.pause(name);
        return find(name);
    }

    @PostMapping("/{name}/resume")
    QueueViews.Detail resume(@PathVariable String name, HttpServletRequest request) throws SQLException {
        Parameters.allow(request, Set.of());
        queues.resume(name);
        return find(name);
    }

    /** 202 and not 200, because the jobs are only waiting again. They come back spread over a minute if nothing else is asked. */
    @PostMapping("/{name}/replay-dead")
    @ResponseStatus(HttpStatus.ACCEPTED)
    BulkReplay replayDead(@PathVariable String name, @RequestParam(defaultValue = "100") int limit,
            @RequestParam(name = "spread_seconds", defaultValue = "60") long spreadSeconds,
            HttpServletRequest request) throws SQLException {
        Parameters.allow(request, Set.of("limit", "spread_seconds"));
        try {
            return client.replayDead(name, limit, Duration.ofSeconds(spreadSeconds));
        } catch (IllegalArgumentException e) {
            throw new ApiException(INVALID_REQUEST, e.getMessage());
        }
    }

    private QueueViews.Detail find(String name) throws SQLException {
        return QueueViews.detail(queues.find(name).orElseThrow(() -> new QueueNotFoundException(name)));
    }
}
