package io.github.shikharsinha7.taskrelay.app.api;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.util.Optional;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** The API as a client sees it: real requests through a real socket. */
final class ApiClient {

    static final String TOKEN = "the-token-of-the-tests";

    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final JsonMapper JSON = JsonMapper.builder().build();

    private final int port;

    ApiClient(int port) {
        this.port = port;
    }

    /** @param text the body as it came */
    record Answer(int status, HttpHeaders headers, String text) {

        Optional<String> contentType() {
            return headers.firstValue("Content-Type");
        }

        Optional<String> location() {
            return headers.firstValue("Location");
        }

        /** A field of the body. */
        JsonNode get(String field) {
            return parse(text).path(field);
        }

        String string(String field) {
            return get(field).asString();
        }
    }

    Answer get(String path) throws Exception {
        return send(request(path).GET());
    }

    /** With no body. */
    Answer post(String path) throws Exception {
        return send(request(path).POST(BodyPublishers.noBody()));
    }

    Answer post(String path, String json) throws Exception {
        return send(request(path).header("Content-Type", "application/json").POST(BodyPublishers.ofString(json)));
    }

    Answer put(String path, String json) throws Exception {
        return send(request(path).header("Content-Type", "application/json").PUT(BodyPublishers.ofString(json)));
    }

    Answer patch(String path, String json) throws Exception {
        return send(request(path).header("Content-Type", "application/json").method("PATCH", BodyPublishers.ofString(json)));
    }

    static JsonNode parse(String json) {
        return JSON.readTree(json);
    }

    /** Enqueues with an Idempotency-Key. */
    Answer post(String path, String json, String idempotencyKey) throws Exception {
        return send(request(path).header("Content-Type", "application/json").header("Idempotency-Key", idempotencyKey)
                .POST(BodyPublishers.ofString(json)));
    }

    /** With the token. For anything the methods above don't do. */
    HttpRequest.Builder request(String path) {
        return anonymous(path).header("Authorization", "Bearer " + TOKEN);
    }

    HttpRequest.Builder anonymous(String path) {
        return HttpRequest.newBuilder(URI.create("http://localhost:" + port + path));
    }

    Answer send(HttpRequest.Builder request) throws Exception {
        HttpResponse<String> response = HTTP.send(request.build(), BodyHandlers.ofString());
        return new Answer(response.statusCode(), response.headers(), response.body());
    }
}
