package org.mifos.connector.gsma.channel;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.MissingNode;
import java.util.Optional;
import java.util.Set;
import org.mifos.connector.common.gsma.dto.RequestStateDTO;
import org.mifos.connector.common.webclient.RestClients;
import org.mifos.connector.common.worker.TransactionFailedException;
import org.mifos.connector.common.worker.TryAgainException;
import org.mifos.connector.gsma.config.ConnectorProperties;
import org.mifos.connector.gsma.config.GsmaProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

/**
 * Calls to channel, which starts the payee's side of a transfer. Channel knows a repeat by its X-CorrelationID and
 * answers it with the first answer, or with 409 while the outcome of the first request isn't known.
 *
 * <p>
 * A TransactionFailedException means that channel said that it started nothing. Every other answer without an ID is a
 * TryAgainException, because the payee may get the money. No exception text or log has a part of a request or an
 * answer.
 */
@Component
public class ChannelClient {

    private static final Logger LOG = LoggerFactory.getLogger(ChannelClient.class);

    private final RestClient http;
    private final ObjectMapper json;

    /** replay: channel already accepted an earlier request with this ID, and this is the answer to that one. */
    public record Accepted(String serverCorrelationId, boolean replay) {
    }

    /** json is a MissingNode if the body can't be read. */
    private record Reply(int status, String body, JsonNode json, boolean replay) {

        /**
         * One of channel's own two forms of a refusal, with a status that it sends in that form. A 406 has the first
         * form too, but it can come after the start.
         */
        boolean saysNothingWasStarted() {
            return json.has("responseCode") && Set.of(400, 404, 405, 412, 415).contains(status)
                    || json.has("error") && json.size() == 1 && Set.of(400, 412).contains(status);
        }
    }

    public ChannelClient(GsmaProperties gsma, ConnectorProperties connector, ObjectMapper json) {
        if (connector.disableSsl()) {
            LOG.warn("camel.disable-ssl is true: the certificate of channel is not checked");
        }
        this.http = (connector.disableSsl() ? RestClients.builder(RestClients.trustAll(), false) : RestClients.builder())
                .baseUrl(gsma.api().channel()).build();
        this.json = json;
    }

    /** Starts a deposit at the tenant. */
    @SuppressWarnings("checkstyle:AvoidHidingCauseException") // its text has the address
    public Accepted deposit(String tenant, String transactionId, String gsmaRequestJson) {
        Reply reply;
        try {
            reply = send(http.post().uri("/channel/gsma/deposit").header("X-CorrelationID", transactionId)
                    .contentType(MediaType.APPLICATION_JSON).body(gsmaRequestJson.getBytes(UTF_8)), tenant);
        } catch (ResourceAccessException noAnswer) {
            throw unclear(transactionId, noAnswer.getCause().getClass().getSimpleName());
        }
        if (reply.saysNothingWasStarted()) {
            throw new TransactionFailedException(String.valueOf(reply.status()), reply.body());
        }
        return state(reply).filter(state -> StringUtils.hasText(state.getServerCorrelationId()) && !"failed".equals(state.getStatus()))
                .map(state -> new Accepted(state.getServerCorrelationId(), reply.replay()))
                .orElseThrow(() -> unclear(transactionId, "HTTP " + reply.status()));
    }

    /** What became of a deposit; empty if channel gives no usable answer. */
    public Optional<RequestStateDTO> requestState(String tenant, String serverCorrelationId) {
        String problem;
        try {
            Reply reply = send(http.get().uri("/channel/requeststates/{id}", serverCorrelationId), tenant);
            Optional<RequestStateDTO> state = state(reply).filter(answer -> answer.getStatus() != null);
            if (state.isPresent()) {
                return state;
            }
            problem = "HTTP " + reply.status();
        } catch (ResourceAccessException noAnswer) {
            problem = noAnswer.getCause().getClass().getSimpleName();
        }
        LOG.warn("Channel gave no state for request {}: {}", serverCorrelationId, problem);
        return Optional.empty();
    }

    /** Sends one request once. */
    private Reply send(RestClient.RequestHeadersSpec<?> request, String tenant) {
        if (tenant != null) {
            request.header("Platform-TenantId", tenant);
        }
        return request.accept(MediaType.APPLICATION_JSON).exchange((sent, answer) -> {
            String body = new String(answer.getBody().readAllBytes(), UTF_8);
            return new Reply(answer.getStatusCode().value(), body, parse(body),
                    "true".equals(answer.getHeaders().getFirst("X-Idempotent-Replay")));
        });
    }

    private JsonNode parse(String body) {
        try {
            return json.readTree(body);
        } catch (JsonProcessingException unreadable) {
            return MissingNode.getInstance();
        }
    }

    private Optional<RequestStateDTO> state(Reply reply) {
        try {
            return reply.status() == 200 ? Optional.ofNullable(json.treeToValue(reply.json(), RequestStateDTO.class)) : Optional.empty();
        } catch (JsonProcessingException unreadable) {
            return Optional.empty();
        }
    }

    private static TryAgainException unclear(String transactionId, String problem) {
        return new TryAgainException(
                "Nobody knows whether channel started the deposit (" + problem + "). Before you try again, look for the "
                        + "X-CorrelationID " + transactionId + " in ops-app. Retry only if there is no payment.");
    }
}
