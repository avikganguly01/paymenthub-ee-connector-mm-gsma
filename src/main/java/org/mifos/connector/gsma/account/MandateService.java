package org.mifos.connector.gsma.account;

import static org.mifos.connector.gsma.camel.config.CamelProperties.MANDATE_CREATE_FAILED;
import static org.mifos.connector.gsma.camel.config.CamelProperties.MANDATE_REFERENCE;
import static org.mifos.connector.gsma.camel.config.CamelProperties.TRANSACTION_ID;
import static org.mifos.connector.gsma.zeebe.ZeebeExpressionVariables.NUMBER_OF_PAYMENTS;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.mifos.connector.common.gsma.dto.DebitMandateDTO;
import org.mifos.connector.common.mojaloop.dto.MoneyData;
import org.mifos.connector.common.mojaloop.dto.PartyIdInfo;
import org.mifos.connector.common.worker.JobVariables;
import org.mifos.connector.common.worker.TryAgainException;
import org.mifos.connector.gsma.config.GsmaProperties;
import org.mifos.connector.gsma.provider.ProviderClient;
import org.mifos.connector.gsma.provider.ProviderClient.Answer;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

/** Has the provider allow later payments from an account, up to an amount. */
@Component
public class MandateService {

    static final int DEFAULT_PAYMENTS = 10;

    private final ProviderClient provider;
    private final ObjectMapper objectMapper;
    private final String account;

    public MandateService(ProviderClient provider, ObjectMapper objectMapper, GsmaProperties gsma) {
        this.provider = provider;
        this.objectMapper = objectMapper;
        this.account = gsma.api().account();
    }

    /** The mandate's reference; empty if the provider took the request and has no result yet. */
    public Optional<String> create(String correlationId, String identifierType, String identifier, TransactionChannelRequestDTO request,
            int payments) throws JsonProcessingException {
        MoneyData limit = PaymentRequest.money(request);
        String now = Instant.now().toString();
        DebitMandateDTO mandate = new DebitMandateDTO();
        mandate.setRequestDate(now);
        mandate.setStartDate(now);
        mandate.setAmountLimit(limit.getAmount());
        mandate.setCurrency(limit.getCurrency());
        mandate.setNumberOfPayments(payments);

        Answer answer = provider.post(correlationId, null, mandate, account + "/{identifierType}/{identifier}/debitmandates",
                identifierType, identifier);
        Optional<String> result = answer.finished() ? Optional.of(answer.json()) : result(correlationId);
        if (result.isEmpty()) {
            return result;
        }
        String reference = objectMapper.readValue(result.get(), DebitMandateDTO.class).getMandateReference();
        if (!StringUtils.hasText(reference)) {
            throw new TryAgainException("The provider's mandate for " + correlationId + " has no reference");
        }
        return Optional.of(reference);
    }

    private Optional<String> result(String correlationId) {
        try {
            return provider.firstAnswer(correlationId);
        } catch (TryAgainException unknown) {
            // the provider took the request, whatever became of this question
            return Optional.empty();
        }
    }

    public Map<String, Object> mandate(Map<String, Object> variables) throws JsonProcessingException {
        String transactionId = JobVariables.requiredAsText(variables, TRANSACTION_ID);
        TransactionChannelRequestDTO request = PaymentRequest.read(objectMapper, variables);
        PartyIdInfo payer = PaymentRequest.party(request.getPayer(), "payer");
        int payments = Objects.requireNonNullElse((Integer) variables.get(NUMBER_OF_PAYMENTS), DEFAULT_PAYMENTS);
        String reference = create(transactionId, PaymentRequest.type(payer), payer.getPartyIdentifier(), request, payments)
                .orElseThrow(() -> new TryAgainException("The provider has no mandate yet for " + transactionId));
        return Map.of(MANDATE_CREATE_FAILED, false, MANDATE_REFERENCE, reference);
    }
}
