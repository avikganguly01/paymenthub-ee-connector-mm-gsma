package org.mifos.connector.gsma.account;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.camel.builder.RouteBuilder;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.springframework.stereotype.Component;

@Component
public class LinksRoute extends RouteBuilder {

    private final LinkService links;
    private final ObjectMapper objectMapper;

    public LinksRoute(LinkService links, ObjectMapper objectMapper) {
        this.links = links;
        this.objectMapper = objectMapper;
    }

    @Override
    public void configure() {
        from("rest:POST:/links").process(exchange -> {
            TransactionChannelRequestDTO request = PaymentRequest.read(objectMapper, exchange.getIn().getBody(String.class),
                    TransactionChannelRequestDTO.class);
            RestAnswers.answerWithId(exchange, correlationId -> links.create(correlationId, request, false));
            // the caller gets only the status
            exchange.getMessage().setBody(null);
        });
        from("rest:PUT:/links/callback/{id}").process(exchange -> RestAnswers.answerCallback(exchange, objectMapper, links::created));
    }
}
