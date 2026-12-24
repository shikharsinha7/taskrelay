package io.github.shikharsinha7.taskrelay.app.api;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.web.filter.OncePerRequestFilter;
import tools.jackson.databind.json.JsonMapper;

/**
 * Lets a request pass if it has {@code Authorization: Bearer <token>} with the one token of this installation. Without a token in
 * the settings nothing passes: forgetting to set one must not open the API to everybody.
 *
 * <p>It's a filter, so it comes before everything else. A stranger can't make the application read a body, and can't find out
 * which paths exist. Comparing takes the same time however much of the token is right, so the time gives nothing away.
 */
class TokenFilter extends OncePerRequestFilter {

    private static final Logger log = LoggerFactory.getLogger(TokenFilter.class);
    private static final String SCHEME = "Bearer ";

    private final byte[] token; // null: none is configured
    private final JsonMapper json;

    TokenFilter(String token, JsonMapper json) {
        this.token = token == null || token.isBlank() ? null : token.strip().getBytes(StandardCharsets.UTF_8);
        this.json = json;
        if (this.token == null) {
            log.warn("no taskrelay.api.token (TASKRELAY_API_TOKEN): every request to /v1 will be refused");
        }
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        if (hasTheToken(request.getHeader(HttpHeaders.AUTHORIZATION))) {
            chain.doFilter(request, response);
            return;
        }
        response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
        response.setHeader(HttpHeaders.WWW_AUTHENTICATE, "Bearer");
        response.setContentType(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
        response.getOutputStream().write(json.writeValueAsBytes(
                ErrorCode.UNAUTHENTICATED.problem("this API needs the header Authorization: Bearer <token>")));
    }

    private boolean hasTheToken(String header) {
        return token != null && header != null && header.regionMatches(true, 0, SCHEME, 0, SCHEME.length())
                && MessageDigest.isEqual(token, header.substring(SCHEME.length()).strip().getBytes(StandardCharsets.UTF_8));
    }
}
