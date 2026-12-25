package org.mifos.connector.gsma.account;

import static org.mifos.connector.gsma.account.RestAnswers.answer;
import static org.mifos.connector.gsma.account.RestAnswers.requestHeader;

import org.apache.camel.builder.RouteBuilder;
import org.mifos.connector.gsma.transfer.ReversalService;
import org.springframework.stereotype.Component;

/** The two paths that answer with the provider's status and body: a new authorization code, and a reversal. */
@Component
public class AuthorizationCodeRoutes extends RouteBuilder {

    private final AuthorizationCodeService authorizationCodes;
    private final ReversalService reversals;

    public AuthorizationCodeRoutes(AuthorizationCodeService authorizationCodes, ReversalService reversals) {
        this.authorizationCodes = authorizationCodes;
        this.reversals = reversals;
    }

    @Override
    public void configure() {
        from("rest:GET:/account/authcode/{identifierType}/{identifier}")
                .process(exchange -> answer(exchange, () -> authorizationCodes.create(requestHeader(exchange, "X-CorrelationID"),
                        requestHeader(exchange, "identifierType"), requestHeader(exchange, "identifier"))));
        from("rest:GET:/transaction/reverse/{correlation}").process(exchange -> answer(exchange,
                () -> reversals.reverse(requestHeader(exchange, "correlation"), requestHeader(exchange, "X-CorrelationID"))));
    }
}
