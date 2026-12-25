package org.mifos.connector.gsma.transfer;

import static org.mifos.connector.gsma.camel.config.CamelProperties.CURRENCY_PAIR;
import static org.mifos.connector.gsma.camel.config.CamelProperties.CURRENCY_PAIR_RATE;
import static org.mifos.connector.gsma.camel.config.CamelProperties.ERROR_INFORMATION;
import static org.mifos.connector.gsma.camel.config.CamelProperties.GSMA_CHANNEL_REQUEST;
import static org.mifos.connector.gsma.camel.config.CamelProperties.QUOTE_ID;
import static org.mifos.connector.gsma.camel.config.CamelProperties.QUOTE_REFERENCE;
import static org.mifos.connector.gsma.camel.config.CamelProperties.RECEIVING_AMOUNT;
import static org.mifos.connector.gsma.camel.config.CamelProperties.RECEIVING_CURRENCY;
import static org.mifos.connector.gsma.camel.config.CamelProperties.SENDER_AMOUNT;
import static org.mifos.connector.gsma.camel.config.CamelProperties.SENDER_CURRENCY;
import static org.mifos.connector.gsma.camel.config.CamelProperties.SERVER_CORRELATION;
import static org.mifos.connector.gsma.camel.config.CamelProperties.STATUS_AVAILABLE;
import static org.mifos.connector.gsma.camel.config.CamelProperties.TRANSACTION_ID;
import static org.mifos.connector.gsma.camel.config.CamelProperties.TRANSACTION_STATUS;
import static org.mifos.connector.gsma.zeebe.ZeebeExpressionVariables.TRANSACTION_FAILED;
import static org.mifos.connector.gsma.zeebe.ZeebeExpressionVariables.TRANSFER_RETRY_COUNT;
import static org.mifos.connector.gsma.zeebe.ZeebeExpressionVariables.TRANSFER_STATE;
import static org.mifos.connector.gsma.zeebe.ZeebeMessages.TRANSFER_MESSAGE;
import static org.mifos.connector.gsma.zeebe.ZeebeMessages.TRANSFER_RESPONSE;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;
import org.mifos.connector.common.gsma.dto.ErrorDTO;
import org.mifos.connector.common.gsma.dto.GSMATransaction;
import org.mifos.connector.common.gsma.dto.InternationalTransferInformation;
import org.mifos.connector.common.gsma.dto.RequestStateDTO;
import org.mifos.connector.common.worker.CannotRetryException;
import org.mifos.connector.common.worker.JobVariables;
import org.mifos.connector.gsma.channel.ChannelClient;
import org.mifos.connector.gsma.channel.ChannelClient.Accepted;
import org.mifos.connector.gsma.zeebe.WorkflowMessages;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

/** Has channel pay the payee, and asks it what became of that. The workflow waits for a message with the result. */
@Component
public class TransferService {

    private static final String PAYEE_TENANT = "payeeTenantId";

    private final ChannelClient channel;
    private final WorkflowMessages workflowMessages;
    private final ObjectMapper objectMapper;

    public TransferService(ChannelClient channel, WorkflowMessages workflowMessages, ObjectMapper objectMapper) {
        this.channel = channel;
        this.workflowMessages = workflowMessages;
        this.objectMapper = objectMapper;
    }

    public Map<String, Object> transfer(Map<String, Object> variables) {
        return sendToPayeesTenant(variables, JobVariables.requiredText(variables, GSMA_CHANNEL_REQUEST));
    }

    public Map<String, Object> internationalTransfer(Map<String, Object> variables) throws JsonProcessingException {
        GSMATransaction transfer = request(variables);
        InternationalTransferInformation information = information(transfer);
        information.setQuoteId((String) variables.get(QUOTE_ID));
        information.setQuotationReference((String) variables.get(QUOTE_REFERENCE));
        return sendToPayeesTenant(variables, objectMapper.writeValueAsString(transfer));
    }

    /** The payee's bank gets the converted amount. */
    public Map<String, Object> payeeDeposit(Map<String, Object> variables) throws JsonProcessingException {
        GSMATransaction transfer = request(variables);
        InternationalTransferInformation information = information(transfer);
        // channel doesn't check these: without an amount or a currency it can start the payee's workflow all the same
        require(transfer.getReceivingLei(), "receivingLei");
        require(information.getReceivingAmount(), "receivingAmount");
        require(information.getReceivingCurrency(), "receivingCurrency");
        GSMATransaction deposit = new GSMATransaction();
        deposit.setDescriptionText("Original Amount = " + transfer.getAmount() + ", currency = " + transfer.getCurrency()
                + ":::: Converted Amount = " + information.getReceivingAmount() + ", currency = " + information.getReceivingCurrency());
        deposit.setAmount(information.getReceivingAmount());
        deposit.setCurrency(information.getReceivingCurrency());
        deposit.setRequestingOrganisationTransactionReference(JobVariables.requiredAsText(variables, TRANSACTION_ID));
        deposit.setCreditParty(transfer.getCreditParty());
        deposit.setDebitParty(transfer.getDebitParty());
        deposit.setReceivingLei(transfer.getReceivingLei());
        deposit.setRequestingLei(transfer.getRequestingLei());
        deposit.setType("transfer");

        Map<String, Object> result = send(variables, transfer.getReceivingLei(), objectMapper.writeValueAsString(deposit));
        result.put(RECEIVING_AMOUNT, information.getReceivingAmount());
        result.put(RECEIVING_CURRENCY, information.getReceivingCurrency());
        result.put(SENDER_AMOUNT, transfer.getAmount());
        result.put(SENDER_CURRENCY, transfer.getCurrency());
        result.put(CURRENCY_PAIR, information.getCurrencyPair());
        result.put(CURRENCY_PAIR_RATE, information.getCurrencyPairRate());
        return result;
    }

    /** Channel refused a deposit. */
    public Map<String, Object> failed(Map<String, Object> variables) {
        workflowMessages.publish(TRANSFER_RESPONSE, JobVariables.requiredAsText(variables, TRANSACTION_ID),
                Map.of(TRANSACTION_FAILED, true, ERROR_INFORMATION, variables.get(ERROR_INFORMATION)));
        return Map.of(TRANSFER_RETRY_COUNT, -1);
    }

    /** The workflow hears only of a clear end. Without one it comes back here by itself, a few times. */
    public Map<String, Object> checkState(Map<String, Object> variables) {
        String transactionId = JobVariables.requiredAsText(variables, TRANSACTION_ID);
        String tenant = request(variables).getReceivingLei();
        // a transfer sent before an upgrade to this version has no ID
        Optional<RequestStateDTO> answer = Optional.ofNullable(variables.get(SERVER_CORRELATION)).map(Object::toString)
                .filter(StringUtils::hasText).flatMap(id -> channel.requestState(tenant, id));
        Map<String, Object> result = new HashMap<>();
        result.put(TRANSFER_RETRY_COUNT, 1 + (Integer) variables.getOrDefault(TRANSFER_RETRY_COUNT, 0));
        result.put(STATUS_AVAILABLE, answer.isPresent());
        answer.ifPresent(state -> {
            result.put(TRANSACTION_STATUS, state.getStatus());
            announce(transactionId, state);
        });
        return result;
    }

    private void announce(String transactionId, RequestStateDTO state) {
        if (state.getStatus().equals("failed")) {
            workflowMessages.publish(TRANSFER_RESPONSE, transactionId,
                    Map.of(TRANSACTION_FAILED, true, ERROR_INFORMATION, reason(state.getError())));
        } else if (state.getStatus().equals("completed")) {
            Map<String, Object> paid = Map.of(TRANSFER_STATE, "COMMITTED", TRANSACTION_FAILED, false);
            workflowMessages.publish(TRANSFER_MESSAGE, transactionId, paid);
            workflowMessages.publish(TRANSFER_RESPONSE, transactionId, paid);
        }
    }

    private static String reason(ErrorDTO error) {
        return Optional.ofNullable(error)
                .flatMap(given -> Stream.of(given.getErrorDescription(), given.getErrorCode()).filter(StringUtils::hasText).findFirst())
                .orElse("No reason given");
    }

    private Map<String, Object> sendToPayeesTenant(Map<String, Object> variables, String request) {
        String tenant = (String) variables.get(PAYEE_TENANT);
        Map<String, Object> result = send(variables, tenant, request);
        result.put(PAYEE_TENANT, tenant);
        return result;
    }

    private Map<String, Object> send(Map<String, Object> variables, String tenant, String request) {
        String transactionId = JobVariables.requiredAsText(variables, TRANSACTION_ID);
        Accepted accepted = channel.deposit(tenant, transactionId, request);
        boolean first = workflowMessages.publish(TRANSFER_RESPONSE, transactionId, Map.of(TRANSACTION_FAILED, false));
        if (!first && !accepted.replay()) {
            // an earlier run was refused and said so, and now the same deposit has started
            throw new CannotRetryException("Channel accepted the deposit " + transactionId
                    + ", but the workflow may have been told before that it failed. Compare both in ops-app before you do anything else.");
        }
        Map<String, Object> result = new HashMap<>();
        result.put(SERVER_CORRELATION, accepted.serverCorrelationId());
        result.put(TRANSFER_RETRY_COUNT, -1);
        return result;
    }

    @SuppressWarnings("checkstyle:AvoidHidingCauseException") // its text can quote the request
    private GSMATransaction request(Map<String, Object> variables) {
        String request = JobVariables.requiredText(variables, GSMA_CHANNEL_REQUEST);
        try {
            GSMATransaction transfer = objectMapper.readValue(request, GSMATransaction.class);
            if (transfer != null) {
                return transfer;
            }
        } catch (JsonProcessingException unreadable) {
            // the same as nothing
        }
        throw new CannotRetryException("Zeebe variable '" + GSMA_CHANNEL_REQUEST + "' is not readable");
    }

    private static void require(String value, String field) {
        if (!StringUtils.hasText(value)) {
            throw new CannotRetryException("Zeebe variable '" + GSMA_CHANNEL_REQUEST + "' has no " + field);
        }
    }

    private static InternationalTransferInformation information(GSMATransaction transfer) {
        if (transfer.getInternationalTransferInformation() == null) {
            throw new CannotRetryException("Zeebe variable '" + GSMA_CHANNEL_REQUEST + "' has no internationalTransferInformation");
        }
        return transfer.getInternationalTransferInformation();
    }
}
