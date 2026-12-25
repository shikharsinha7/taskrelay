package io.github.shikharsinha7.taskrelay.app.api;

import static io.github.shikharsinha7.taskrelay.app.api.ErrorCode.INVALID_REQUEST;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.InputStream;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.springframework.core.MethodParameter;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.HandlerInterceptor;

/**
 * Refuses what an endpoint would pass over without a word: a parameter that it doesn't have, one without a value or with two, and a body
 * that it doesn't read. Somebody who pauses a queue with {@code {"seconds": 60}} would otherwise have paused it for good.
 *
 * <p>What an endpoint has is read from its method, so a new one is covered without anybody thinking of it. The fields of a body are up to
 * {@link JsonBody}.
 */
final class NothingIsIgnored implements HandlerInterceptor {

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        if (handler instanceof HandlerMethod endpoint) {
            Set<String> known = parametersOf(endpoint);
            parametersIn(request).forEach((name, values) -> check(name, values, known));
            if (hasABody(request) && !readsABody(endpoint)) {
                throw new ApiException(INVALID_REQUEST, "this request must not have a body, because nothing would read it");
            }
        }
        return true;
    }

    private static Set<String> parametersOf(HandlerMethod endpoint) {
        return Arrays.stream(endpoint.getMethodParameters()).filter(parameter -> parameter.hasParameterAnnotation(RequestParam.class))
                .map(NothingIsIgnored::nameOf).collect(Collectors.toSet());
    }

    private static String nameOf(MethodParameter parameter) {
        String name = parameter.getParameterAnnotation(RequestParam.class).name();
        return name.isEmpty() ? parameter.getParameter().getName() : name;
    }

    private static Map<String, String[]> parametersIn(HttpServletRequest request) {
        try {
            return request.getParameterMap();
        } catch (IllegalStateException e) { // such as ?queue=%ff, which isn't UTF-8
            throw new ApiException(INVALID_REQUEST, "the parameters can't be read. They have to be name=value, in percent-encoded UTF-8");
        }
    }

    private static void check(String name, String[] values, Set<String> known) {
        if (!known.contains(name)) {
            throw new ApiException(INVALID_REQUEST, "unknown parameter \"" + name + "\"");
        }
        if (values.length > 1) {
            throw new ApiException(INVALID_REQUEST, "the parameter " + name + " is there " + values.length + " times");
        }
        if (values[0].isEmpty()) { // the default would take its place. Most likely a variable in somebody's script was empty
            throw new ApiException(INVALID_REQUEST, "the parameter " + name + " has no value");
        }
        if (values[0].indexOf('\0') >= 0) {
            throw new ApiException(INVALID_REQUEST, "the parameter " + name + " contains the character NUL, and PostgreSQL has no text with it");
        }
    }

    private static boolean readsABody(HandlerMethod endpoint) {
        return Arrays.stream(endpoint.getMethodParameters()).anyMatch(parameter -> parameter.getParameterType() == InputStream.class);
    }

    /** The fields of a form don't count, as they are parameters. */
    private static boolean hasABody(HttpServletRequest request) {
        String type = request.getContentType();
        boolean form = type != null && type.startsWith(MediaType.APPLICATION_FORM_URLENCODED_VALUE);
        return !form && (request.getContentLengthLong() > 0 || request.getHeader(HttpHeaders.TRANSFER_ENCODING) != null);
    }
}
