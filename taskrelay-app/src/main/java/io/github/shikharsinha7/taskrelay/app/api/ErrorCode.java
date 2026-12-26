package io.github.shikharsinha7.taskrelay.app.api;

import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;

/** The {@code code} of a problem, for clients to branch on. design.md, section 6, says what each one means. */
enum ErrorCode {

    INVALID_REQUEST(HttpStatus.BAD_REQUEST),
    INVALID_PRIORITY(HttpStatus.BAD_REQUEST),
    INVALID_CRON(HttpStatus.BAD_REQUEST),
    INVALID_TIMEZONE(HttpStatus.BAD_REQUEST),
    UNAUTHENTICATED(HttpStatus.UNAUTHORIZED),
    JOB_NOT_FOUND(HttpStatus.NOT_FOUND),
    QUEUE_NOT_FOUND(HttpStatus.NOT_FOUND),
    SCHEDULE_NOT_FOUND(HttpStatus.NOT_FOUND),
    JOB_NOT_CANCELLABLE(HttpStatus.CONFLICT),
    JOB_NOT_DEAD(HttpStatus.CONFLICT),
    DEDUPE_KEY_TAKEN(HttpStatus.CONFLICT),
    SCHEDULE_NAME_TAKEN(HttpStatus.CONFLICT),
    PAYLOAD_TOO_LARGE(HttpStatus.CONTENT_TOO_LARGE),
    IDEMPOTENCY_KEY_REUSED(HttpStatus.UNPROCESSABLE_CONTENT),
    UNKNOWN_JOB_TYPE(HttpStatus.UNPROCESSABLE_CONTENT),
    INTERNAL(HttpStatus.INTERNAL_SERVER_ERROR),
    TRY_AGAIN(HttpStatus.SERVICE_UNAVAILABLE);

    private final HttpStatus status;

    ErrorCode(HttpStatus status) {
        this.status = status;
    }

    ProblemDetail problem(String detail) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, detail);
        problem.setProperty("code", name());
        return problem;
    }
}
