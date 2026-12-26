package io.github.shikharsinha7.taskrelay.app.api;

import static io.github.shikharsinha7.taskrelay.app.api.ErrorCode.INVALID_REQUEST;
import static io.github.shikharsinha7.taskrelay.app.api.ErrorCode.UNKNOWN_JOB_TYPE;

import io.github.shikharsinha7.taskrelay.PayloadTooLargeException;
import io.github.shikharsinha7.taskrelay.app.demo.DemoHandlers;
import io.github.shikharsinha7.taskrelay.schedule.InvalidCronException;
import io.github.shikharsinha7.taskrelay.schedule.InvalidTimezoneException;
import io.github.shikharsinha7.taskrelay.schedule.MissedRunPolicy;
import io.github.shikharsinha7.taskrelay.schedule.Schedule;
import io.github.shikharsinha7.taskrelay.schedule.ScheduleAdmin;
import io.github.shikharsinha7.taskrelay.schedule.ScheduleNotFoundException;
import io.github.shikharsinha7.taskrelay.schedule.ScheduleSettings;
import io.github.shikharsinha7.taskrelay.schedule.Triggered;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Set;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/** Cron schedules over HTTP: create, look, change, run one by hand, delete. The rules are those of {@link ScheduleAdmin}. */
@RestController
@OnlyWithoutAWorker
@RequestMapping("/v1/schedules")
class ScheduleController {

    private static final Set<String> FIELDS = Set.of("name", "cron_expr", "timezone", "queue", "job_type", "payload", "missed_run_policy",
            "catch_up_limit", "grace_seconds", "enabled");

    private static final int RUNS_SHOWN = 20;

    private final ScheduleAdmin schedules;
    private final DemoHandlers handlers;

    ScheduleController(ScheduleAdmin schedules, DemoHandlers handlers) {
        this.schedules = schedules;
        this.handlers = handlers;
    }

    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<ScheduleViews.Detail> create(InputStream body) throws IOException, SQLException {
        JsonBody fields = JsonBody.read(body, FIELDS);
        Schedule created = refusingBadInput(() -> schedules.create(settingsFrom(fields)));
        return ResponseEntity.created(URI.create("/v1/schedules/" + created.id())).body(ScheduleViews.detail(created));
    }

    @GetMapping
    ScheduleViews.All list() throws SQLException {
        return ScheduleViews.all(schedules.list());
    }

    @GetMapping("/{id}")
    ScheduleViews.WithRuns get(@PathVariable long id) throws SQLException {
        return ScheduleViews.withRuns(schedules.find(id).orElseThrow(() -> new ScheduleNotFoundException(id)), schedules.runs(id, RUNS_SHOWN));
    }

    /** What the body leaves out stays as it is. */
    @PatchMapping(path = "/{id}", consumes = MediaType.APPLICATION_JSON_VALUE)
    ScheduleViews.Detail change(@PathVariable long id, InputStream body) throws IOException, SQLException {
        JsonBody fields = JsonBody.read(body, FIELDS);
        return ScheduleViews.detail(refusingBadInput(() -> schedules.change(id, settingsFrom(fields))));
    }

    /** 202 for a new job, 200 if the schedule has run in this very second already and the answer is that job. */
    @PostMapping("/{id}/trigger")
    ResponseEntity<ScheduleViews.Receipt> trigger(@PathVariable long id) throws SQLException {
        Triggered triggered = refusingBadInput(() -> schedules.trigger(id)); // somebody may have changed it with SQL
        return ResponseEntity.status(triggered.deduplicated() ? HttpStatus.OK : HttpStatus.ACCEPTED).body(ScheduleViews.receipt(triggered));
    }

    @DeleteMapping("/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void delete(@PathVariable long id) throws SQLException {
        schedules.delete(id);
    }

    private ScheduleSettings settingsFrom(JsonBody body) {
        String type = body.string("job_type");
        if (type != null && !handlers.types().contains(type)) { // or each of its jobs would be claimed and given back, over and over
            throw new ApiException(UNKNOWN_JOB_TYPE, "no handler for jobs of type \"" + type + "\"");
        }
        return ScheduleSettings.builder()
                .name(body.string("name"))
                .cronExpr(body.string("cron_expr"))
                .timezone(body.string("timezone"))
                .queue(body.string("queue"))
                .jobType(type)
                .payload(body.json("payload"))
                .missedRunPolicy(policy(body.string("missed_run_policy")))
                .catchUpLimit(body.wholeNumber("catch_up_limit"))
                .graceSeconds(body.wholeNumber("grace_seconds"))
                .enabled(body.trueOrFalse("enabled"))
                .build();
    }

    private static MissedRunPolicy policy(String name) {
        return name == null ? null : Arrays.stream(MissedRunPolicy.values()).filter(policy -> policy.name().equals(name)).findFirst().orElseThrow(() ->
                new ApiException(INVALID_REQUEST, "missed_run_policy must be CATCH_UP, SKIP_TO_LATEST or IGNORE"));
    }

    private interface Action<T> {
        T run() throws SQLException;
    }

    /** Some mistakes have a code of their own, and {@link ApiErrors} knows them. Whatever else the core doesn't accept is a bad request. */
    private static <T> T refusingBadInput(Action<T> action) throws SQLException {
        try {
            return action.run();
        } catch (InvalidCronException | InvalidTimezoneException | PayloadTooLargeException e) {
            throw e;
        } catch (IllegalArgumentException e) {
            throw new ApiException(INVALID_REQUEST, e.getMessage());
        }
    }
}
