package io.github.shikharsinha7.taskrelay.app.api;

import io.github.shikharsinha7.taskrelay.BulkReplay;
import io.github.shikharsinha7.taskrelay.JobClient;
import jakarta.servlet.http.HttpServletRequest;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Set;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/** Whole queues over HTTP. So far that is one thing: bringing back what died while something was broken. */
@RestController
@OnlyWithoutAWorker
@RequestMapping("/v1/queues")
class QueueController {

    private final JobClient client;

    QueueController(JobClient client) {
        this.client = client;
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
            throw new ApiException(ErrorCode.INVALID_REQUEST, e.getMessage());
        }
    }
}
