package org.mifos.connector.gsma.account;

import static org.mifos.connector.gsma.camel.config.CamelProperties.ACCOUNT_ACTION;
import static org.mifos.connector.gsma.camel.config.CamelProperties.ACCOUNT_RESPONSE;
import static org.mifos.connector.gsma.camel.config.CamelProperties.IS_API_CALL;
import static org.mifos.connector.gsma.zeebe.ZeebeExpressionVariables.PARTY_LOOKUP_FAILED;

import org.apache.camel.LoggingLevel;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.model.dataformat.JsonLibrary;
import org.mifos.connector.common.gsma.dto.AccountBalanceResponseDTO;
import org.mifos.connector.common.gsma.dto.AccountNameResponseDTO;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
@SuppressWarnings("checkstyle:whitespaceafter")
public class AccountRoutes extends RouteBuilder {

    @Autowired
    private AccountResponseProcessor accountResponseProcessor;

    @Override
    public void configure() throws Exception {

        /**
         * Route when account API call was successful
         */
        from("direct:account-success").id("account-success").choice()
                .when(exchange -> exchange.getProperty(ACCOUNT_ACTION, String.class).equals("status"))
                .log(LoggingLevel.INFO, "Routing to account status handler").to("direct:account-status-handler")
                .when(exchange -> exchange.getProperty(ACCOUNT_ACTION, String.class).equals("balance"))
                .log(LoggingLevel.INFO, "Routing to account balance handler").to("direct:account-balance-handler")
                .when(exchange -> exchange.getProperty(ACCOUNT_ACTION, String.class).equals("accountname"))
                .log(LoggingLevel.INFO, "Routing to account name handler").to("direct:account-name-handler").otherwise()
                .log(LoggingLevel.INFO, "No routing specified for this type of action.").endChoice();

        /**
         * Account balance response handler
         */
        from("direct:account-balance-handler").id("account-balance-handler").unmarshal()
                .json(JsonLibrary.Jackson, AccountBalanceResponseDTO.class).process(exchange -> {
                    exchange.setProperty(ACCOUNT_RESPONSE, exchange.getIn().getBody(AccountBalanceResponseDTO.class).getCurrentBalance());
                });

        /**
         * Account status response handler
         */
        from("direct:account-status-handler").id("account-status-handler").log(LoggingLevel.INFO, "Inside account status handler")
                .setProperty(PARTY_LOOKUP_FAILED, constant(false)).process(accountResponseProcessor);

        /**
         * Account name response handler
         */
        from("direct:account-name-handler").id("account-name-handler").unmarshal().json(JsonLibrary.Jackson, AccountNameResponseDTO.class)
                .process(exchange -> {
                    exchange.setProperty(ACCOUNT_RESPONSE, exchange.getIn().getBody(AccountNameResponseDTO.class).getName().getFullName());
                });

        /**
         * Base route for accounts
         */
        from("direct:account-route").id("account-route")
                .log(LoggingLevel.INFO, "Getting ${exchangeProperty." + ACCOUNT_ACTION + "} for Identifier")
                .log(LoggingLevel.INFO, "Completed ${exchangeProperty." + ACCOUNT_ACTION + "} ${body}").choice()
                .when(exchange -> exchange.getProperty(IS_API_CALL, String.class).equals("true"))
                .log(LoggingLevel.INFO, "Setting off API response").otherwise().choice()
                .when(header("CamelHttpResponseCode").isEqualTo("200")).to("direct:account-success").otherwise()
                .to("direct:account-success").endChoice().endChoice();
    }
}
