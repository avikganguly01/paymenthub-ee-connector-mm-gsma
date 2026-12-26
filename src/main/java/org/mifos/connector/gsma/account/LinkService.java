package org.mifos.connector.gsma.account;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.mifos.connector.gsma.zeebe.ZeebeExpressionVariables.LINK_CREATE_FAILED;
import static org.mifos.connector.gsma.zeebe.ZeebeExpressionVariables.LINK_CREATION_COUNT;
import static org.mifos.connector.gsma.zeebe.ZeebeMessages.LINK_RESPONSE;
import static org.mifos.connector.gsma.zeebe.ZeebeVariables.ERROR_INFORMATION;
import static org.mifos.connector.gsma.zeebe.ZeebeVariables.IS_RTP_REQUEST;
import static org.mifos.connector.gsma.zeebe.ZeebeVariables.LINK_REFERENCE;
import static org.mifos.connector.gsma.zeebe.ZeebeVariables.TRANSACTION_ID;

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
import org.mifos.connector.gsma.config.ConnectorProperties;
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
            ConnectorProperties connector) {
        this.provider = provider;
        this.workflowMessages = workflowMessages;
        this.objectMapper = objectMapper;
        this.account = gsma.api().account();
        this.callback = connector.host() + "/links/callback/";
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

    /** The provider's callback for a link. False if the provider doesn't confirm a result yet. */
    public boolean created(String id, RequestStateDTO state) {
        return switch (String.valueOf(state.getStatus())) {
            case "completed", "failed" -> provider.confirm(id, () -> reference(id, provider.result(LinksDTO.class, id)),
                    reference -> announce(id, reference), reason -> announceFailure(id, reason));
            // another callback follows
            case "pending" -> true;
            default -> throw new TryAgainException("The callback for " + id + " has no known status");
        };
    }

    public Map<String, Object> link(Map<String, Object> variables) throws JsonProcessingException {
        String transactionId = JobVariables.requiredAsText(variables, TRANSACTION_ID);
        boolean payeeInitiated = Boolean.parseBoolean(JobVariables.requiredAsText(variables, IS_RTP_REQUEST));
        Map<String, Object> counted = counted(variables);
        Answer answer = create(transactionId, PaymentRequest.read(objectMapper, variables), payeeInitiated);
        if (answer.finished()) {
            announce(transactionId, reference(transactionId, objectMapper.readValue(answer.json(), LinksDTO.class)));
        }
        return counted;
    }

    /** The provider refused the link. */
    public Map<String, Object> linkFailed(Map<String, Object> variables) {
        announceFailure(JobVariables.requiredAsText(variables, TRANSACTION_ID), variables.get(ERROR_INFORMATION));
        return counted(variables);
    }

    private static String reference(String transactionId, LinksDTO link) {
        if (!StringUtils.hasText(link.getLinkReference())) {
            throw new TryAgainException("The provider's link for " + transactionId + " has no reference");
        }
        return link.getLinkReference();
    }

    private void announce(String transactionId, String reference) {
        workflowMessages.publish(LINK_RESPONSE, transactionId, Map.of(LINK_CREATE_FAILED, false, LINK_REFERENCE, reference));
    }

    private void announceFailure(String transactionId, Object reason) {
        workflowMessages.publish(LINK_RESPONSE, transactionId, Map.of(LINK_CREATE_FAILED, true, ERROR_INFORMATION, reason));
    }

    private static Map<String, Object> counted(Map<String, Object> variables) {
        return Map.of(LINK_CREATION_COUNT, 1 + (Integer) variables.getOrDefault(LINK_CREATION_COUNT, -1));
    }
}
