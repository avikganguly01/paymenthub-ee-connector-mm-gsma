package org.mifos.connector.gsma.account;

import static org.mifos.connector.gsma.account.RestAnswers.requestHeader;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Optional;
import org.apache.camel.builder.RouteBuilder;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.mifos.connector.gsma.provider.ProviderClient.Answer;
import org.springframework.stereotype.Component;

@Component
public class DebitMandateRoute extends RouteBuilder {

    private final MandateService mandates;
    private final ObjectMapper objectMapper;

    public DebitMandateRoute(MandateService mandates, ObjectMapper objectMapper) {
        this.mandates = mandates;
        this.objectMapper = objectMapper;
    }

    @Override
    public void configure() {
        from("rest:POST:/account/debitmandate/{identifierType}/{identifier}").process(exchange -> {
            TransactionChannelRequestDTO request = PaymentRequest.read(objectMapper, exchange.getIn().getBody(String.class),
                    TransactionChannelRequestDTO.class);
            String identifierType = requestHeader(exchange, "identifierType");
            String identifier = requestHeader(exchange, "identifier");
            RestAnswers.answerWithId(exchange, correlationId -> {
                Optional<String> reference = mandates.create(correlationId, identifierType, identifier, request,
                        MandateService.DEFAULT_PAYMENTS);
                return new Answer(reference.isPresent(), reference.isPresent() ? 201 : 202, reference.orElse(null), null);
            });
            RestAnswers.dropErrorBody(exchange);
        });
    }
}
