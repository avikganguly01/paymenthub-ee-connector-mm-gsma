package org.mifos.connector.gsma.account;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.mifos.connector.gsma.camel.config.CamelProperties.ERROR_INFORMATION;
import static org.mifos.connector.gsma.camel.config.CamelProperties.IS_RTP_REQUEST;
import static org.mifos.connector.gsma.camel.config.CamelProperties.LINK_REFERENCE;
import static org.mifos.connector.gsma.camel.config.CamelProperties.TRANSACTION_ID;
import static org.mifos.connector.gsma.zeebe.ZeebeExpressionVariables.LINK_CREATE_FAILED;
import static org.mifos.connector.gsma.zeebe.ZeebeExpressionVariables.LINK_CREATION_COUNT;
import static org.mifos.connector.gsma.zeebe.ZeebeMessages.LINK_RESPONSE;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Map;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.mifos.connector.common.gsma.dto.GsmaParty;
import org.mifos.connector.common.gsma.dto.LinksDTO;
import org.mifos.connector.common.gsma.dto.RequestStateDTO;
import org.mifos.connector.common.mojaloop.dto.PartyIdInfo;
import org.mifos.connector.common.worker.JobVariables;
import org.mifos.connector.common.worker.TryAgainException;
import org.mifos.connector.gsma.config.ConnectorCamelProperties;
import org.mifos.connector.gsma.config.GsmaProperties;
import org.mifos.connector.gsma.provider.ProviderClient;
import org.mifos.connector.gsma.provider.ProviderClient.Answer;
import org.mifos.connector.gsma.zeebe.WorkflowMessages;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.util.UriUtils;

/** Has the provider link two accounts. The workflow waits for a message with the link's reference. */
@Component
public class LinkService {

    private final ProviderClient provider;
    private final WorkflowMessages workflowMessages;
    private final ObjectMapper objectMapper;
    private final String account;
    private final String callback;

    public LinkService(ProviderClient provider, WorkflowMessages workflowMessages, ObjectMapper objectMapper, GsmaProperties gsma,
            ConnectorCamelProperties camel) {
        this.provider = provider;
        this.workflowMessages = workflowMessages;
        this.objectMapper = objectMapper;
        this.account = gsma.api().account();
        this.callback = camel.host() + "/links/callback/";
    }

    /** Adds the payee to the payer's account or, if the payee asks for the money, the payer to the payee's. */
    public Answer create(String correlationId, TransactionChannelRequestDTO request, boolean payeeInitiated) {
        PartyIdInfo payer = PaymentRequest.party(request.getPayer(), "payer");
        PartyIdInfo payee = PaymentRequest.party(request.getPayee(), "payee");
        PartyIdInfo source = payeeInitiated ? payer : payee;
        PartyIdInfo destination = payeeInitiated ? payee : payer;

        GsmaParty party = new GsmaParty();
        party.setKey(PaymentRequest.type(source));
        party.setValue(source.getPartyIdentifier());
        LinksDTO link = new LinksDTO();
        link.setStatus("active");
        link.setMode("both");
        link.setSourceAccountIdentifiers(new GsmaParty[] { party });
        return provider.post(correlationId, callback + UriUtils.encodePathSegment(correlationId, UTF_8), link,
                account + "/{identifierType}/{identifier}/links", PaymentRequest.type(destination), destination.getPartyIdentifier());
    }

    /** The provider's callback for a link. */
    public void created(String id, RequestStateDTO state) {
        switch (String.valueOf(state.getStatus())) {
            case "completed" -> announce(id, provider.result(LinksDTO.class, id));
            case "failed" -> announceFailure(id, WorkflowMessages.reason(state.getError()));
            case "pending" -> {
                // another callback follows
            }
            default -> throw new TryAgainException("The callback for " + id + " has no known status");
        }
    }

    public Map<String, Object> link(Map<String, Object> variables) throws JsonProcessingException {
        String transactionId = JobVariables.requiredAsText(variables, TRANSACTION_ID);
        boolean payeeInitiated = Boolean.parseBoolean(JobVariables.requiredAsText(variables, IS_RTP_REQUEST));
        Map<String, Object> counted = counted(variables);
        Answer answer = create(transactionId, PaymentRequest.read(objectMapper, variables), payeeInitiated);
        if (answer.finished()) {
            announce(transactionId, objectMapper.readValue(answer.json(), LinksDTO.class));
        }
        return counted;
    }

    /** The provider refused the link. */
    public Map<String, Object> linkFailed(Map<String, Object> variables) {
        announceFailure(JobVariables.requiredAsText(variables, TRANSACTION_ID), variables.get(ERROR_INFORMATION));
        return counted(variables);
    }

    private void announce(String transactionId, LinksDTO link) {
        if (!StringUtils.hasText(link.getLinkReference())) {
            throw new TryAgainException("The provider's link for " + transactionId + " has no reference");
        }
        workflowMessages.publish(LINK_RESPONSE, transactionId, Map.of(LINK_CREATE_FAILED, false, LINK_REFERENCE, link.getLinkReference()));
    }

    private void announceFailure(String transactionId, Object reason) {
        workflowMessages.publish(LINK_RESPONSE, transactionId, Map.of(LINK_CREATE_FAILED, true, ERROR_INFORMATION, reason));
    }

    private static Map<String, Object> counted(Map<String, Object> variables) {
        return Map.of(LINK_CREATION_COUNT, 1 + (Integer) variables.getOrDefault(LINK_CREATION_COUNT, -1));
    }
}
