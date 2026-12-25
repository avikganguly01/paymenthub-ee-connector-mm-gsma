package org.mifos.connector.gsma.account;

import static org.mifos.connector.gsma.account.RestAnswers.requestHeader;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.function.BinaryOperator;
import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.mifos.connector.gsma.provider.ProviderClient.Answer;
import org.springframework.stereotype.Component;

@Component
public class BillsRoute extends RouteBuilder {

    private final BillService bills;
    private final ObjectMapper objectMapper;

    public BillsRoute(BillService bills, ObjectMapper objectMapper) {
        this.bills = bills;
        this.objectMapper = objectMapper;
    }

    @Override
    public void configure() {
        from("rest:GET:/account/bills/{identifierType}/{identifier}").process(exchange -> list(exchange, bills::bills));
        from("rest:GET:/account/billcompanies/{identifierType}/{identifier}").process(exchange -> list(exchange, bills::companies));
        from("rest:POST:/bills/payment").process(exchange -> {
            TransactionChannelRequestDTO request = PaymentRequest.read(objectMapper, exchange.getIn().getBody(String.class),
                    TransactionChannelRequestDTO.class);
            RestAnswers.answerWithId(exchange, correlationId -> bills.pay(correlationId, request));
        });
        from("rest:PUT:/bills/payment/callback/{id}").process(exchange -> RestAnswers.answerCallback(exchange, objectMapper, bills::paid));
    }

    private static void list(Exchange exchange, BinaryOperator<String> list) {
        RestAnswers.answer(exchange, () -> new Answer(true, 200,
                list.apply(requestHeader(exchange, "identifierType"), requestHeader(exchange, "identifier")), null));
        RestAnswers.dropErrorBody(exchange);
    }
}
