package io.github.shikharsinha7.taskrelay.app.api;

import jakarta.servlet.http.HttpServletRequest;
import java.util.Collections;
import java.util.Set;

/** Parameters in the URL. Like the fields of a body, they have to be spelt right: see {@link JsonBody}. */
final class Parameters {

    private Parameters() {
    }

    static void allow(HttpServletRequest request, Set<String> known) {
        for (String name : Collections.list(request.getParameterNames())) {
            if (!known.contains(name)) {
                throw new ApiException(ErrorCode.INVALID_REQUEST, "unknown parameter \"" + name + "\"");
            }
        }
    }
}
