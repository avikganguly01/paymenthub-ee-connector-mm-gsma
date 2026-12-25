package org.mifos.connector.gsma.account;

import java.util.concurrent.Callable;
import org.apache.camel.Exchange;
import org.apache.camel.Message;
import org.apache.camel.builder.RouteBuilder;
import org.mifos.connector.common.worker.TryAgainException;
import org.mifos.connector.gsma.provider.ProviderClient.Answer;
import org.mifos.connector.gsma.transfer.ReversalService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClientResponseException;

/** The two paths that answer with the provider's status and body: a new authorization code, and a reversal. */
@Component
public class AuthorizationCodeRoutes extends RouteBuilder {

    private static final Logger logger = LoggerFactory.getLogger(AuthorizationCodeRoutes.class);

    private final AuthorizationCodeService authorizationCodes;
    private final ReversalService reversals;

    public AuthorizationCodeRoutes(AuthorizationCodeService authorizationCodes, ReversalService reversals) {
        this.authorizationCodes = authorizationCodes;
        this.reversals = reversals;
    }

    @Override
    public void configure() {
        from("rest:GET:/account/authcode/{identifierType}/{identifier}").process(exchange -> answer(exchange, () -> authorizationCodes
                .create(header(exchange, "X-CorrelationID"), header(exchange, "identifierType"), header(exchange, "identifier"))));
        from("rest:GET:/transaction/reverse/{correlation}").process(exchange -> answer(exchange,
                () -> reversals.reverse(header(exchange, "correlation"), header(exchange, "X-CorrelationID"))));
    }

    private static String header(Exchange exchange, String name) {
        return exchange.getIn().getHeader(name, String.class);
    }

    private static void answer(Exchange exchange, Callable<Answer> call) {
        Message message = exchange.getMessage();
        int status;
        String contentType = "application/json";
        String body;
        try {
            Answer answer = call.call();
            status = answer.status();
            body = answer.json();
        } catch (Exception failure) {
            if (failure.getCause() instanceof RestClientResponseException error) {
                status = error.getStatusCode().value();
                contentType = error.getResponseHeaders().getFirst(Exchange.CONTENT_TYPE);
                body = error.getResponseBodyAsString();
                logger.warn("{} failed: the provider answered HTTP {}", exchange.getFromEndpoint(), status);
            } else {
                // only the texts we write ourselves, on one line
                logger.warn("{} failed: {}", exchange.getFromEndpoint(),
                        failure instanceof TryAgainException ? failure.getMessage().replaceAll("\\v", " ")
                                : failure.getClass().getSimpleName());
                status = 500;
                body = null;
            }
        }
        message.removeHeaders("*");
        message.setHeader(Exchange.HTTP_RESPONSE_CODE, status);
        message.setHeader(Exchange.CONTENT_TYPE, contentType);
        message.setBody(body);
    }
}
