package org.mifos.connector.gsma.state;

import static org.mifos.connector.gsma.camel.config.CamelProperties.ERROR_INFORMATION;
import static org.mifos.connector.gsma.camel.config.CamelProperties.RECEIVING_TENANT;
import static org.mifos.connector.gsma.camel.config.CamelProperties.SERVER_CORRELATION;
import static org.mifos.connector.gsma.camel.config.CamelProperties.STATUS_AVAILABLE;
import static org.mifos.connector.gsma.camel.config.CamelProperties.TRANSACTION_STATUS;
import static org.mifos.connector.gsma.zeebe.ZeebeExpressionVariables.TRANSACTION_FAILED;

import org.apache.camel.Exchange;
import org.apache.camel.LoggingLevel;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.model.dataformat.JsonLibrary;
import org.mifos.connector.common.gsma.dto.ErrorDTO;
import org.mifos.connector.common.gsma.dto.RequestStateDTO;
import org.mifos.connector.gsma.config.GsmaProperties;
import org.mifos.connector.gsma.transfer.TransferResponseProcessor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class TransactionStateRoute extends RouteBuilder {

    @Autowired
    private TransferResponseProcessor transferResponseProcessor;

    private final String channelURL;

    public TransactionStateRoute(GsmaProperties gsmaProperties) {
        this.channelURL = gsmaProperties.api().channel();
    }

    @Override
    public void configure() throws Exception {

        /**
         * Route to check state and assign flags
         */
        from("direct:transaction-state-check").id("transaction-state-check").to("direct:transaction-state").process(exchange -> {
            if (exchange.getProperty(STATUS_AVAILABLE, Boolean.class)) {
                if (exchange.getProperty(TRANSACTION_STATUS, String.class).equals("failed")) {
                    exchange.setProperty(ERROR_INFORMATION,
                            exchange.getIn().getBody(RequestStateDTO.class).getError().getErrorDescription());
                    exchange.setProperty(TRANSACTION_FAILED, true);
                } else if (exchange.getProperty(TRANSACTION_STATUS, String.class).equals("completed")) {
                    exchange.setProperty(TRANSACTION_FAILED, false);
                }
            } else {
                exchange.setProperty(TRANSACTION_FAILED, true);
            }
        }).process(transferResponseProcessor);

        /**
         * Base Route for Transaction State
         */
        from("direct:transaction-state").id("transaction-state").log(LoggingLevel.INFO, "Transaction State route started").choice()
                .when(exchangeProperty(SERVER_CORRELATION).isNotNull()).to("direct:get-transaction-state-channel")
                .log(LoggingLevel.INFO, "Transaction State API response: ${body}").choice()
                .when(header("CamelHttpResponseCode").isEqualTo("200")).to("direct:transaction-state-success").otherwise()
                .log(LoggingLevel.INFO, "Transaction State Request Unsuccessful").to("direct:transaction-state-error").endChoice()
                .otherwise().log(LoggingLevel.INFO, "No Server Correlation ID in the workflow").to("direct:transaction-state-error")
                .endChoice();

        /**
         * Route to call Transaction State API
         */
        from("direct:get-transaction-state-channel").id("get-transaction-state-channel").removeHeader("*")
                .setHeader(Exchange.HTTP_METHOD, constant("GET"))
                .setHeader("Platform-TenantId", simple("${exchangeProperty." + RECEIVING_TENANT + "}"))
                .toD(channelURL + "/channel/requeststates" + "/${exchangeProperty." + SERVER_CORRELATION + "}"
                        + "?bridgeEndpoint=true&throwExceptionOnFailure=false");

        /**
         * Error route handler
         */
        from("direct:transaction-state-error").id("transaction-state-error").log(LoggingLevel.INFO, "Error in getting Transaction State")
                .unmarshal().json(JsonLibrary.Jackson, ErrorDTO.class).process(exchange -> {
                    exchange.setProperty(STATUS_AVAILABLE, false);
                    exchange.setProperty(ERROR_INFORMATION, exchange.getIn().getBody(ErrorDTO.class).getErrorDescription());
                });
        /**
         * Success route handler
         */
        from("direct:transaction-state-success").id("transaction-state-success")
                .log(LoggingLevel.INFO, "Transaction State request successful").unmarshal().json(JsonLibrary.Jackson, RequestStateDTO.class)
                .process(exchange -> {
                    String status = exchange.getIn().getBody(RequestStateDTO.class).getStatus();
                    exchange.setProperty(TRANSACTION_STATUS, status);
                    exchange.setProperty(STATUS_AVAILABLE, true);
                });
    }
}
