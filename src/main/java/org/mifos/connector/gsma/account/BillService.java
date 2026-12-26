package org.mifos.connector.gsma.account;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.mifos.connector.gsma.zeebe.ZeebeExpressionVariables.BILLS_STATUS_ERROR;
import static org.mifos.connector.gsma.zeebe.ZeebeExpressionVariables.TRANSFER_RETRY_COUNT;
import static org.mifos.connector.gsma.zeebe.ZeebeVariables.ERROR_INFORMATION;
import static org.mifos.connector.gsma.zeebe.ZeebeVariables.SERVER_CORRELATION;
import static org.mifos.connector.gsma.zeebe.ZeebeVariables.TRANSACTION_ID;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.mifos.connector.common.gsma.dto.BillPaymentDTO;
import org.mifos.connector.common.gsma.dto.RequestStateDTO;
import org.mifos.connector.common.mojaloop.dto.MoneyData;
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

/** Lists and pays the bills of an account. The workflow waits for a message that says whether the bill is paid. */
@Component
public class BillService {

    /** The provider chooses these words itself. One that isn't here is unclear. */
    private static final Set<String> PAID = Set.of("completed", "paid");
    private static final String PENDING = "pending";
    private static final String[] STATUS_FIELDS = { "transactionStatus", "billPaymentStatus", "status" };

    private final ProviderClient provider;
    private final WorkflowMessages workflowMessages;
    private final ObjectMapper objectMapper;
    private final String account;
    private final String callback;

    public BillService(ProviderClient provider, WorkflowMessages workflowMessages, ObjectMapper objectMapper, GsmaProperties gsma,
            ConnectorProperties connector) {
        this.provider = provider;
        this.workflowMessages = workflowMessages;
        this.objectMapper = objectMapper;
        this.account = gsma.api().account() + "/{identifierType}/{identifier}";
        this.callback = connector.host() + "/bills/payment/callback/";
    }

    public String bills(String identifierType, String identifier) {
        return provider.get(String.class, account + "/bills", identifierType, identifier);
    }

    public String companies(String identifierType, String identifier) {
        return provider.get(String.class, account + "/billcompanies", identifierType, identifier);
    }

    /** The payee's identifier is the reference of the bill. */
    public Answer pay(String correlationId, TransactionChannelRequestDTO request) {
        MoneyData money = PaymentRequest.money(request);
        PartyIdInfo payer = PaymentRequest.party(request.getPayer(), "payer");
        BillPaymentDTO payment = new BillPaymentDTO();
        payment.setAmountPaid(money.getAmount());
        payment.setCurrency(money.getCurrency());
        return provider.post(correlationId, callback + UriUtils.encodePathSegment(correlationId, UTF_8), payment,
                account + "/bills/{reference}/payments", payer.getPartyIdType(), payer.getPartyIdentifier(),
                PaymentRequest.party(request.getPayee(), "payee").getPartyIdentifier());
    }

    /** The provider's callback for a payment. False if the provider doesn't confirm a result yet. */
    public boolean paid(String id, RequestStateDTO state) {
        return switch (String.valueOf(state.getStatus())) {
            case "completed", "failed" -> provider.confirm(id, () -> storedPayment(id), payment -> workflowMessages.paid(id),
                    reason -> workflowMessages.notPaid(id, reason));
            // another callback follows
            case PENDING -> true;
            default -> throw new TryAgainException("The callback for " + id + " has no known status");
        };
    }

    private JsonNode storedPayment(String id) {
        JsonNode payment = provider.result(JsonNode.class, id);
        if (!isPaid(id, payment)) {
            throw new TryAgainException("The provider's payment for " + id + " is still pending");
        }
        return payment;
    }

    public Map<String, Object> payment(Map<String, Object> variables) throws JsonProcessingException {
        String transactionId = JobVariables.requiredAsText(variables, TRANSACTION_ID);
        Answer answer = pay(transactionId, PaymentRequest.read(objectMapper, variables));
        if (answer.finished() && isPaid(transactionId, objectMapper.readTree(answer.json()))) {
            workflowMessages.paid(transactionId);
        }
        Map<String, Object> result = new HashMap<>();
        // without a number the workflow can't decide whether to ask for the state of the payment
        result.put(TRANSFER_RETRY_COUNT, -1);
        if (StringUtils.hasText(answer.serverCorrelationId())) {
            result.put(SERVER_CORRELATION, answer.serverCorrelationId());
        }
        return result;
    }

    /**
     * A payment that the provider created can still be open, or have failed. If it has no status, the fields that only
     * a payment has are the sign.
     */
    private static boolean isPaid(String transactionId, JsonNode payment) {
        List<String> states = texts(payment, STATUS_FIELDS);
        boolean known = states.isEmpty() ? !texts(payment, "amountPaid", "serviceProviderPaymentReference").isEmpty()
                : states.stream().allMatch(state -> PAID.contains(state) || state.equals(PENDING));
        if (!known || Stream.of(STATUS_FIELDS).anyMatch(field -> payment.path(field).isContainerNode())) {
            throw new TryAgainException("The provider made a payment for " + transactionId + ", but doesn't say that the bill is paid");
        }
        return !states.contains(PENDING);
    }

    private static List<String> texts(JsonNode json, String... fields) {
        return Stream.of(fields).map(field -> json.path(field).asText("").toLowerCase(Locale.ROOT)).filter(StringUtils::hasText).toList();
    }

    /** The provider refused the payment. */
    public Map<String, Object> paymentFailed(Map<String, Object> variables) {
        workflowMessages.notPaid(JobVariables.requiredAsText(variables, TRANSACTION_ID), variables.get(ERROR_INFORMATION));
        return Map.of();
    }

    public Map<String, Object> validate(Map<String, Object> variables) {
        TransactionChannelRequestDTO request = PaymentRequest.read(objectMapper, variables);
        PartyIdInfo payer = PaymentRequest.party(request.getPayer(), "payer");
        String reference = PaymentRequest.party(request.getPayee(), "payee").getPartyIdentifier();
        JsonNode bills = provider.get(JsonNode.class, account + "/bills", payer.getPartyIdType(), payer.getPartyIdentifier());
        if (!bills.isArray()) {
            throw new TryAgainException("The provider's answer is not a list of bills");
        }
        if (StreamSupport.stream(bills.spliterator(), false).anyMatch(bill -> bill.path("billReference").asText().equals(reference))) {
            return Map.of(BILLS_STATUS_ERROR, false);
        }
        return Map.of(BILLS_STATUS_ERROR, true, ERROR_INFORMATION, "Bill Reference not present in account.");
    }
}
