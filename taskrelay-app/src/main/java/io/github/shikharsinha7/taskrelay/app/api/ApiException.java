package io.github.shikharsinha7.taskrelay.app.api;

import org.springframework.http.ProblemDetail;

/** The API refuses the request, and says why. For what the queue itself refuses, the core has exceptions of its own. */
class ApiException extends RuntimeException {

    private final ErrorCode code;

    ApiException(ErrorCode code, String detail) {
        super(detail);
        this.code = code;
    }

    ProblemDetail problem() {
        return code.problem(getMessage());
    }
}
