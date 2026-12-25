package org.mifos.connector.gsma.transfer;

import static org.mifos.connector.gsma.camel.config.CamelProperties.CORRELATION_ID;
import static org.mifos.connector.gsma.camel.config.CamelProperties.GSMA_CHANNEL_REQUEST;
import static org.mifos.connector.gsma.camel.config.CamelProperties.TRANSACTION_ID;
import static org.mifos.connector.gsma.zeebe.ZeebeExpressionVariables.TRANSACTION_FAILED;

import org.apache.camel.Exchange;
import org.apache.camel.LoggingLevel;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.model.dataformat.JsonLibrary;
import org.mifos.connector.common.gsma.dto.RequestStateDTO;
import org.mifos.connector.gsma.config.GsmaProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class TransferRoutes extends RouteBuilder {

    @Autowired
    private TransferResponseProcessor transferResponseProcessor;

    private final String channelURL;

    @Autowired
    private CorrelationIDStore correlationIDStore;

    private Logger logger = LoggerFactory.getLogger(this.getClass());

    public TransferRoutes(GsmaProperties gsmaProperties) {
        this.channelURL = gsmaProperties.api().channel();
    }

    @Override
    public void configure() {

        /**
         * Base route for transactions
         */
        from("direct:transfer-route").id("transfer-route").log(LoggingLevel.INFO, "Transfer route started")
                .log(LoggingLevel.INFO, "Moving on to API call").to("direct:send-request-to-payee-route")
                .log(LoggingLevel.INFO, "Status: ${header.CamelHttpResponseCode}")
                .log(LoggingLevel.INFO, "Transaction API response: ${body}").to("direct:transaction-response-handler");

        /**
         * Route to handle async API responses
         */
        from("direct:transaction-response-handler").id("transaction-response-handler").choice()
                .when(header("CamelHttpResponseCode").isEqualTo("200")).log(LoggingLevel.INFO, "Transaction request successful").unmarshal()
                .json(JsonLibrary.Jackson, RequestStateDTO.class).process(exchange -> {
                    correlationIDStore.addMapping(exchange.getIn().getBody(RequestStateDTO.class).getServerCorrelationId(),
                            exchange.getProperty(CORRELATION_ID, String.class));
                    logger.info("Saved correlationId mapping");
                }).otherwise().log(LoggingLevel.ERROR, "Transaction request unsuccessful").process(exchange -> {
                    exchange.setProperty(TRANSACTION_ID, exchange.getProperty(CORRELATION_ID));
                }).setProperty(TRANSACTION_FAILED, constant(true)).process(transferResponseProcessor);

        from("direct:send-request-to-payee-route").removeHeader("*").setHeader(Exchange.HTTP_METHOD, constant("POST"))
                .setHeader("Content-Type", constant("application/json")).process(exchange -> {
                    exchange.getIn().setHeader("Platform-TenantId", exchange.getProperty("payeeTenantId"));
                    logger.info("Tenant ID: {}", exchange.getProperty("payeeTenantId"));
                }).setBody(exchange -> exchange.getProperty(GSMA_CHANNEL_REQUEST))
                .log(LoggingLevel.INFO, "Transaction Request Body: ${body}")
                .toD(channelURL + "/channel/gsma/deposit" + "?bridgeEndpoint=true&throwExceptionOnFailure=false")
                .log(LoggingLevel.INFO, "Channel API called, response: ${body}");

    }
}
