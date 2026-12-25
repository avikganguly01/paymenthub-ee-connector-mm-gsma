package org.mifos.connector.gsma.account;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.mifos.connector.gsma.camel.config.CamelProperties.ERROR_INFORMATION;
import static org.mifos.connector.gsma.camel.config.CamelProperties.GSMA_CHANNEL_REQUEST;
import static org.mifos.connector.gsma.camel.config.CamelProperties.GSMA_QUOTE_FAILED;
import static org.mifos.connector.gsma.camel.config.CamelProperties.QUOTE_ID;
import static org.mifos.connector.gsma.camel.config.CamelProperties.QUOTE_REFERENCE;
import static org.mifos.connector.gsma.camel.config.CamelProperties.TRANSACTION_ID;
import static org.mifos.connector.gsma.zeebe.ZeebeExpressionVariables.QUOTE_RETRY_COUNT;
import static org.mifos.connector.gsma.zeebe.ZeebeMessages.GSMA_QUOTE_RESPONSE;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.mifos.connector.common.gsma.dto.GSMATransaction;
import org.mifos.connector.common.gsma.dto.QuotesDTO;
import org.mifos.connector.common.worker.CannotRetryException;
import org.mifos.connector.common.worker.JobVariables;
import org.mifos.connector.common.worker.TryAgainException;
import org.mifos.connector.gsma.provider.ProviderClient;
import org.mifos.connector.gsma.provider.ProviderClient.Answer;
import org.mifos.connector.gsma.zeebe.WorkflowMessages;
import org.springframework.stereotype.Component;

/** Asks the provider for the price of an international transfer. The workflow waits for a message with the result. */
@Component
public class QuoteService {

    private final ProviderClient provider;
    private final WorkflowMessages workflowMessages;
    private final ObjectMapper objectMapper;

    public QuoteService(ProviderClient provider, WorkflowMessages workflowMessages, ObjectMapper objectMapper) {
        this.provider = provider;
        this.workflowMessages = workflowMessages;
        this.objectMapper = objectMapper;
    }

    public Map<String, Object> quote(Map<String, Object> variables) throws JsonProcessingException {
        String transactionId = JobVariables.requiredAsText(variables, TRANSACTION_ID);
        GSMATransaction transfer = transfer(JobVariables.requiredText(variables, GSMA_CHANNEL_REQUEST));
        QuotesDTO request = new QuotesDTO();
        request.setRequestDate(Instant.now().toString());
        request.setCreditParty(transfer.getCreditParty());
        request.setDebitParty(transfer.getDebitParty());
        request.setRequestAmount(transfer.getAmount());
        request.setRequestCurrency(transfer.getCurrency());
        request.setSenderKyc(transfer.getSenderKyc());
        request.setType("inttransfer");

        // an ID of its own: under the transaction's, the provider would take a later payment for a repeat of the quote
        String correlationId = UUID.nameUUIDFromBytes((transactionId + "-quote").getBytes(UTF_8)).toString();
        Answer answer = provider.post(correlationId, null, request, "/quotations");
        if (!answer.finished()) {
            throw new TryAgainException("The provider has no quote yet for " + transactionId);
        }
        QuotesDTO quote = objectMapper.readValue(answer.json(), QuotesDTO.class);
        Map<String, Object> result = new HashMap<>();
        result.put(QUOTE_ID, quote.getQuotes()[0].getQuoteId());
        result.put(QUOTE_REFERENCE, quote.getQuotationReference());
        result.put(GSMA_QUOTE_FAILED, false);
        workflowMessages.publish(GSMA_QUOTE_RESPONSE, transactionId, result);
        return counted(variables);
    }

    @SuppressWarnings("checkstyle:AvoidHidingCauseException") // its text can quote the request
    private GSMATransaction transfer(String channelRequest) {
        try {
            return objectMapper.readValue(channelRequest, GSMATransaction.class);
        } catch (JsonProcessingException unreadable) {
            throw new CannotRetryException("Zeebe variable '" + GSMA_CHANNEL_REQUEST + "' is not readable");
        }
    }

    public Map<String, Object> failed(Map<String, Object> variables) {
        workflowMessages.publish(GSMA_QUOTE_RESPONSE, JobVariables.requiredAsText(variables, TRANSACTION_ID),
                Map.of(GSMA_QUOTE_FAILED, true, ERROR_INFORMATION, variables.get(ERROR_INFORMATION)));
        return counted(variables);
    }

    private static Map<String, Object> counted(Map<String, Object> variables) {
        return Map.of(QUOTE_RETRY_COUNT, 1 + (Integer) variables.getOrDefault(QUOTE_RETRY_COUNT, -1));
    }
}
