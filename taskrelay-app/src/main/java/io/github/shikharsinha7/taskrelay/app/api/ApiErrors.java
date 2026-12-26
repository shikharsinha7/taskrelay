package io.github.shikharsinha7.taskrelay.app.api;

import io.github.shikharsinha7.taskrelay.DedupeKeyTakenException;
import io.github.shikharsinha7.taskrelay.EnqueueKeyReusedException;
import io.github.shikharsinha7.taskrelay.JobNotCancellableException;
import io.github.shikharsinha7.taskrelay.JobNotDeadException;
import io.github.shikharsinha7.taskrelay.JobNotFoundException;
import io.github.shikharsinha7.taskrelay.PayloadTooLargeException;
import io.github.shikharsinha7.taskrelay.QueueNotFoundException;
import io.github.shikharsinha7.taskrelay.schedule.InvalidCronException;
import io.github.shikharsinha7.taskrelay.schedule.InvalidTimezoneException;
import io.github.shikharsinha7.taskrelay.schedule.ScheduleNameTakenException;
import io.github.shikharsinha7.taskrelay.schedule.ScheduleNotFoundException;
import java.sql.SQLException;
import java.sql.SQLTransientException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

/**
 * Every error leaves the API as {@code application/problem+json} with a {@code code}.
 *
 * <ul>
 * <li>What the queue refuses has an exception of its own in the core. If a job is in the way, or is in another state than it
 *     should be, the problem names the job or the state too.
 * <li>Spring's own errors, such as an id that isn't a number or a path that doesn't exist, are written by the class this extends.
 *     They only get a code here.
 * <li>If the database can't be reached, or is too busy, it's worth trying again: 503.
 * <li>Anything else is a bug: 500, with the stack trace in the log and nothing about it in the answer.
 * </ul>
 */
@RestControllerAdvice
class ApiErrors extends ResponseEntityExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(ApiErrors.class);

    @ExceptionHandler
    ProblemDetail refused(ApiException e) {
        return e.problem();
    }

    @ExceptionHandler
    ProblemDetail noSuchJob(JobNotFoundException e) {
        return ErrorCode.JOB_NOT_FOUND.problem(e.getMessage());
    }

    @ExceptionHandler
    ProblemDetail noSuchQueue(QueueNotFoundException e) {
        return ErrorCode.QUEUE_NOT_FOUND.problem(e.getMessage());
    }

    @ExceptionHandler
    ProblemDetail noSuchSchedule(ScheduleNotFoundException e) {
        return ErrorCode.SCHEDULE_NOT_FOUND.problem(e.getMessage());
    }

    @ExceptionHandler
    ProblemDetail scheduleNameTaken(ScheduleNameTakenException e) {
        return ErrorCode.SCHEDULE_NAME_TAKEN.problem(e.getMessage());
    }

    @ExceptionHandler
    ProblemDetail invalidCron(InvalidCronException e) {
        return ErrorCode.INVALID_CRON.problem(e.getMessage());
    }

    @ExceptionHandler
    ProblemDetail invalidTimezone(InvalidTimezoneException e) {
        return ErrorCode.INVALID_TIMEZONE.problem(e.getMessage());
    }

    @ExceptionHandler
    ProblemDetail notCancellable(JobNotCancellableException e) {
        return with("status_of_job", e.status(), ErrorCode.JOB_NOT_CANCELLABLE.problem(e.getMessage()));
    }

    @ExceptionHandler
    ProblemDetail notDead(JobNotDeadException e) {
        return with("status_of_job", e.status(), ErrorCode.JOB_NOT_DEAD.problem(e.getMessage()));
    }

    @ExceptionHandler
    ProblemDetail dedupeKeyTaken(DedupeKeyTakenException e) {
        return with("other_job_id", e.holderJobId(), ErrorCode.DEDUPE_KEY_TAKEN.problem(e.getMessage()));
    }

    @ExceptionHandler
    ProblemDetail idempotencyKeyReused(EnqueueKeyReusedException e) {
        return with("other_job_id", e.existingJobId(), ErrorCode.IDEMPOTENCY_KEY_REUSED.problem(
                "this Idempotency-Key belongs to job " + e.existingJobId() + ", which has another type or payload"));
    }

    @ExceptionHandler
    ProblemDetail tooLarge(PayloadTooLargeException e) {
        return ErrorCode.PAYLOAD_TOO_LARGE.problem(e.getMessage() + "; store it somewhere and enqueue a reference to it");
    }

    @ExceptionHandler
    ProblemDetail databaseError(SQLException e) {
        if (!isTemporary(e)) {
            return bug(e);
        }
        log.warn("the database could not answer: {}", e.toString());
        return ErrorCode.TRY_AGAIN.problem("the database is not available at the moment");
    }

    /**
     * No connection to be had, or it broke (class 08), too many of them (53), the server is shutting down or has cancelled a
     * statement that took too long (57), or two transactions got in each other's way (40).
     */
    private static boolean isTemporary(SQLException e) {
        String state = String.valueOf(e.getSQLState());
        return e instanceof SQLTransientException || state.startsWith("08") || state.startsWith("53") || state.startsWith("57")
                || state.startsWith("40");
    }

    @ExceptionHandler
    ProblemDetail bug(Exception e) {
        log.error("unexpected error", e);
        return ErrorCode.INTERNAL.problem("internal error");
    }

    @Override
    protected ResponseEntity<Object> handleExceptionInternal(Exception e, Object body, HttpHeaders headers,
            HttpStatusCode status, WebRequest request) {
        ResponseEntity<Object> response = super.handleExceptionInternal(e, body, headers, status, request);
        if (response != null && response.getBody() instanceof ProblemDetail problem) {
            boolean bad = status.value() == HttpStatus.BAD_REQUEST.value();
            problem.setProperty("code", bad ? ErrorCode.INVALID_REQUEST.name() : HttpStatus.valueOf(status.value()).name());
        }
        return response;
    }

    private static ProblemDetail with(String property, Object value, ProblemDetail problem) {
        problem.setProperty(property, value);
        return problem;
    }
}
