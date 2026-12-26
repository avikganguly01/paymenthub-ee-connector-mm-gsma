package org.mifos.connector.gsma.provider;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.MissingNode;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.Instant;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import org.mifos.connector.common.gsma.dto.ResponseLinkDTO;
import org.mifos.connector.common.webclient.RestClients;
import org.mifos.connector.common.worker.CannotRetryException;
import org.mifos.connector.common.worker.TransactionFailedException;
import org.mifos.connector.common.worker.TryAgainException;
import org.mifos.connector.gsma.config.GsmaProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientResponseException;
import org.springframework.web.util.UriComponentsBuilder;

/**
 * Calls to the mobile-money provider: token, headers, and what its answers mean, by section 3.2 of the GSMA Mobile
 * Money API 1.2.0. The provider refuses a second request with the same X-CorrelationID as DuplicateRequest, and
 * /responses/{id} has the link to what the first one led to.
 *
 * <p>
 * A TransactionFailedException means that the provider clearly said no. Every answer that isn't clear is a
 * TryAgainException, because the money may have moved. The text of an exception has the status and the ID, and never a
 * part of a request or an answer. If the provider answered with an error, the cause is a RestClientResponseException
 * with that answer, for a path that passes it on to its caller.
 */
@Component
public class ProviderClient {

    private static final Logger logger = LoggerFactory.getLogger(ProviderClient.class);
    private static final Set<String> CATEGORIES = Set.of("BusinessRule", "Validation", "Identification");
    /** The status of a request. Even a completed one is not the created object itself. */
    private static final Set<String> REQUEST_STATES = Set.of("pending", "completed");
    /** Nothing, or a . or .. between slashes: with these the rest would be another address. */
    private static final Pattern MISLEADING = Pattern.compile("^$|(^|/)\\.\\.?(/|$)");

    private final RestClient http;
    private final String host;
    private final AccessTokens tokens;
    private final ObjectMapper json;

    /**
     * finished: json is the created object. Otherwise the result comes later. status and json are the provider's; a
     * repeat has 201 if its result is known, else 202. serverCorrelationId may be null.
     */
    public record Answer(boolean finished, int status, String json, String serverCorrelationId) {
    }

    /** json is a MissingNode if the body can't be read. */
    private record Reply(int status, HttpHeaders headers, String body, JsonNode json) {

        /**
         * An error that blames the request. The code has to be one word: it reaches incidents, and without it nobody
         * knows whether this is a DuplicateRequest.
         */
        boolean isGsmaError() {
            return (status == 400 || status == 404) && CATEGORIES.contains(json.path("errorCategory").asText())
                    && json.path("errorCode").asText().matches("\\w+");
        }

        boolean isDuplicate() {
            return isGsmaError() && json.path("errorCode").asText().equalsIgnoreCase("DuplicateRequest");
        }
    }

    /** The provider answered the question for the result with 404. */
    private static final class NoResultException extends TryAgainException {

        NoResultException(String correlationId) {
            super("The provider has no result for " + correlationId);
        }
    }

    public ProviderClient(GsmaProperties gsma, AccessTokens tokens, ObjectMapper json) {
        this.http = RestClients.builder().build();
        this.host = gsma.api().host();
        this.tokens = tokens;
        this.json = json;
    }

    /** For a String the body as it is. */
    public <T> T get(Class<T> type, String path, Object... pathValues) {
        String question = "GET " + path;
        Reply reply = send(http.get().uri(address(path, pathValues)), question);
        if (reply.status() != 200) {
            throw refusalOrUnclear(reply, question);
        }
        return read(type, reply, question);
    }

    /** callbackUrl null: no X-Callback-URL header. */
    @SuppressWarnings("checkstyle:AvoidHidingCauseException") // it has the answer to another question
    public Answer post(String correlationId, String callbackUrl, Object body, String path, Object... pathValues) {
        String question = "request " + correlationId;
        Reply reply = send(http.post().uri(address(path, pathValues)).contentType(MediaType.APPLICATION_JSON).headers(headers -> {
            headers.set("X-CorrelationID", correlationId);
            if (callbackUrl != null) {
                headers.set("X-Callback-URL", callbackUrl);
            }
        }).body(write(body)), question);
        if (reply.status() / 100 == 2) {
            return new Answer(isFinished(reply, question), reply.status(), reply.body(),
                    reply.json().path("serverCorrelationId").asText(null));
        }
        if (!reply.isGsmaError()) {
            throw unclear(reply, question);
        }
        // A repeat can be refused only because the first request took the money, so what is known of the first one
        // counts.
        try {
            return stored(correlationId);
        } catch (NoResultException nothing) {
            // only the answer to this request is left
        } catch (TryAgainException unknown) {
            // Without a cause: a caller would take the lookup's status for the answer to this request.
            throw new TryAgainException(unknown.getMessage());
        }
        if (reply.isDuplicate()) {
            return new Answer(false, 202, reply.body(), null);
        }
        throw refusalOrUnclear(reply, question);
    }

    /** What the provider stored for this ID; empty while it has no result yet. */
    public Optional<String> firstAnswer(String correlationId) {
        try {
            Answer first = stored(correlationId);
            return first.finished() ? Optional.of(first.json()) : Optional.empty();
        } catch (NoResultException nothing) {
            return Optional.empty();
        }
    }

    /** The same, but it is an exception too if there is no result yet. */
    public <T> T result(Class<T> type, String correlationId) {
        Answer first = stored(correlationId);
        if (!first.finished()) {
            throw new TryAgainException("The provider is still working on " + correlationId);
        }
        return read(type, new Reply(200, HttpHeaders.EMPTY, first.json(), parse(first.json())),
                "the question for the result of " + correlationId);
    }

    /**
     * For a callback, which is only a hint: asks the question and hands on the result, or the reason of a refusal.
     * False, and a line in the log, if the provider has neither yet. What can't be handed on is still an exception.
     */
    public <T> boolean confirm(String correlationId, Supplier<T> question, Consumer<T> result, Consumer<Object> refusal) {
        T answer;
        try {
            answer = question.get();
        } catch (TransactionFailedException refused) {
            refusal.accept(refused.variables().get("errorInformation"));
            return true;
        } catch (TryAgainException unknown) {
            logger.warn("The callback for {} is not confirmed: {}", correlationId, unknown.getMessage());
            return false;
        }
        result.accept(answer);
        return true;
    }

    /** What the first request with this ID led to, or what is known of it so far. */
    private Answer stored(String correlationId) {
        String question = "the question for the result of " + correlationId;
        Reply response = send(http.get().uri(address("/responses/{id}", correlationId)), question);
        if (response.status() == 404) {
            throw because(response, new NoResultException(correlationId));
        }
        if (response.status() != 200) {
            throw unclear(response, question);
        }
        String path = path(read(ResponseLinkDTO.class, response, question).getLink(), question);
        Reply result = send(http.get().uri(URI.create(host + "/" + path)), question);
        if (result.status() != 200) {
            throw unclear(result, question);
        }
        if (path.startsWith("errors/")) {
            throw refusalOrUnclear(new Reply(400, result.headers(), result.body(), result.json()), question);
        }
        boolean finished = isFinished(result, question);
        return new Answer(finished, finished ? 201 : 202, result.body(), result.json().path("serverCorrelationId").asText(null));
    }

    /** Whether a 2xx answer has the created object, and not a request that is still being worked on. */
    private static boolean isFinished(Reply reply, String question) {
        JsonNode json = reply.json();
        String state = json.path("status").asText().toLowerCase(Locale.ROOT);
        boolean later = reply.status() == 202 || json.hasNonNull("serverCorrelationId") || REQUEST_STATES.contains(state);
        boolean failed = json.has("errorCategory") || json.hasNonNull("errorCode") || state.equals("failed");
        if (failed || !later && (reply.status() > 201 || !json.isObject() || json.isEmpty())) {
            throw unclear(reply, question);
        }
        return !later;
    }

    private URI address(String path, Object... pathValues) {
        for (Object value : pathValues) {
            if (MISLEADING.matcher(Objects.toString(value, "")).find()) {
                throw new CannotRetryException("An identifier for " + path + " is missing or can't be part of an address");
            }
        }
        return UriComponentsBuilder.fromUriString(host + path).encode().buildAndExpand(pathValues).toUri();
    }

    /** The link's path below our address of the provider. A link to another host isn't followed. */
    private static String path(String link, String question) {
        try {
            URI target = new URI(Objects.requireNonNullElse(link, ""));
            String path = StringUtils.trimLeadingCharacter(target.toString(), '/');
            if (!path.isEmpty() && !target.isAbsolute() && target.getRawAuthority() == null) {
                return path;
            }
        } catch (URISyntaxException unreadable) {
            // its text quotes the link
        }
        throw new TryAgainException("The provider's answer to " + question + " has no link to follow");
    }

    /** Sends one request once. */
    @SuppressWarnings("checkstyle:AvoidHidingCauseException") // its text has the address
    private Reply send(RestClient.RequestHeadersSpec<?> request, String question) {
        String token = tokens.get();
        try {
            return request.header("X-Date", Instant.now().toString()).headers(headers -> headers.setBearerAuth(token))
                    .exchange((sent, answer) -> {
                        if (answer.getStatusCode().value() == 401) {
                            tokens.forget();
                        }
                        String body = new String(answer.getBody().readAllBytes(), UTF_8);
                        return new Reply(answer.getStatusCode().value(), answer.getHeaders(), body, parse(body));
                    });
        } catch (ResourceAccessException noAnswer) {
            throw new TryAgainException(
                    "No answer from the provider to " + question + ": " + noAnswer.getCause().getClass().getSimpleName());
        }
    }

    private static RuntimeException refusalOrUnclear(Reply reply, String question) {
        if (!reply.isGsmaError() || reply.isDuplicate()) {
            return unclear(reply, question);
        }
        String code = reply.json().path("errorCode").asText();
        String description = reply.json().path("errorDescription").asText("");
        return because(reply, new TransactionFailedException(code, StringUtils.hasText(description) ? description : code));
    }

    private static RuntimeException unclear(Reply reply, String question) {
        TryAgainException unclear = new TryAgainException("Unclear answer from the provider to " + question + ": HTTP " + reply.status());
        return reply.status() / 100 == 2 ? unclear : because(reply, unclear);
    }

    private static RuntimeException because(Reply reply, RuntimeException failure) {
        failure.initCause(new RestClientResponseException("HTTP " + reply.status(), HttpStatusCode.valueOf(reply.status()), "",
                reply.headers(), reply.body().getBytes(UTF_8), UTF_8));
        return failure;
    }

    private JsonNode parse(String body) {
        try {
            return json.readTree(body);
        } catch (JsonProcessingException unreadable) {
            return MissingNode.getInstance();
        }
    }

    @SuppressWarnings("checkstyle:AvoidHidingCauseException") // its text can quote the answer
    private <T> T read(Class<T> type, Reply reply, String question) {
        try {
            T value = type == String.class ? type.cast(reply.body()) : json.treeToValue(reply.json(), type);
            if (value != null && !reply.json().isMissingNode() && !reply.json().has("errorCategory")) {
                return value;
            }
        } catch (JsonProcessingException unreadable) {
            // the same as no JSON at all
        }
        throw unclear(reply, question);
    }

    private byte[] write(Object body) {
        try {
            return json.writeValueAsBytes(body);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("The request can't be written as JSON", e);
        }
    }
}
