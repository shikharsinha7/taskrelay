package io.github.shikharsinha7.taskrelay.app.api;

import static io.github.shikharsinha7.taskrelay.app.api.ErrorCode.INVALID_REQUEST;

import java.io.IOException;
import java.io.InputStream;
import java.util.Set;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Strict reading of a request's body: one JSON object with the fields that the endpoint knows, each of the right type.
 * A misspelt {@code dedup_key} that nobody complains about would cost somebody a day.
 */
final class JsonBody {

    /** A payload can be 64 KiB, and the same JSON takes more room with spaces and with characters written as &#92;u00e9. */
    static final int MAX_BYTES = 512 * 1024;

    /**
     * Numbers keep every digit, because the payload is somebody else's data. As a double, 0.1000000000000000055 would arrive at
     * the handler as 0.1.
     */
    private static final JsonMapper STRICT = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .build();

    private final JsonNode object;

    private JsonBody(JsonNode object) {
        this.object = object;
    }

    static JsonBody read(InputStream body, Set<String> knownFields) throws IOException {
        byte[] bytes = body.readNBytes(MAX_BYTES + 1);
        if (bytes.length > MAX_BYTES) {
            throw new ApiException(ErrorCode.PAYLOAD_TOO_LARGE, "the request is larger than " + MAX_BYTES + " bytes");
        }
        JsonNode parsed;
        try {
            parsed = STRICT.readTree(bytes);
        } catch (JacksonException e) {
            throw new ApiException(INVALID_REQUEST, "the body is not valid JSON: " + e.getOriginalMessage());
        }
        if (!parsed.isObject()) {
            throw new ApiException(INVALID_REQUEST, "the body must be a JSON object");
        }
        for (String field : parsed.propertyNames()) {
            if (!knownFields.contains(field)) {
                throw new ApiException(INVALID_REQUEST, "unknown field \"" + field + "\"");
            }
        }
        return new JsonBody(parsed);
    }

    /** Null if the field isn't there. {@code "field": null} means the same. */
    private JsonNode value(String field) {
        JsonNode value = object.get(field);
        return value == null || value.isNull() ? null : value;
    }

    String string(String field) {
        JsonNode value = value(field);
        if (value != null && !value.isString()) {
            throw new ApiException(INVALID_REQUEST, field + " must be a string");
        }
        return value == null ? null : value.stringValue();
    }

    /** Neither "5" nor 5.0 is a whole number here. */
    Integer wholeNumber(String field) {
        JsonNode value = value(field);
        if (value != null && !value.isIntegralNumber()) {
            throw new ApiException(INVALID_REQUEST, field + " must be a whole number");
        }
        if (value != null && !value.canConvertToInt()) {
            throw new ApiException(INVALID_REQUEST, field + " is out of range");
        }
        return value == null ? null : value.intValue();
    }

    /** Neither "true" nor 1 is one of the two. */
    Boolean trueOrFalse(String field) {
        JsonNode value = value(field);
        if (value != null && !value.isBoolean()) {
            throw new ApiException(INVALID_REQUEST, field + " must be true or false");
        }
        return value == null ? null : value.booleanValue();
    }

    /** Any JSON at all, as text. */
    String json(String field) {
        JsonNode value = value(field);
        return value == null ? null : value.toString();
    }
}
