package org.mifos.connector.gsma.account;

import static org.mifos.connector.gsma.camel.config.CamelProperties.CORRELATION_ID;
import static org.mifos.connector.gsma.camel.config.CamelProperties.ERROR_INFORMATION;
import static org.mifos.connector.gsma.zeebe.ZeebeExpressionVariables.PARTY_LOOKUP_FAILED;
import static org.mifos.connector.gsma.zeebe.ZeebeMessages.ACCOUNT_STATUS;

import java.util.HashMap;
import java.util.Map;
import org.apache.camel.Exchange;
import org.apache.camel.Processor;
import org.mifos.connector.gsma.zeebe.WorkflowMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class AccountResponseProcessor implements Processor {

    @Autowired
    private WorkflowMessages workflowMessages;

    private Logger logger = LoggerFactory.getLogger(this.getClass());

    @Override
    public void process(Exchange exchange) {

        Map<String, Object> variables = new HashMap<>();

        Object isPayeePartyLookupFailed = exchange.getProperty(PARTY_LOOKUP_FAILED);
        if (isPayeePartyLookupFailed != null && (boolean) isPayeePartyLookupFailed) {
            variables.put(ERROR_INFORMATION, exchange.getIn().getBody(String.class));
            variables.put(PARTY_LOOKUP_FAILED, true);
        } else {
            variables.put(PARTY_LOOKUP_FAILED, false);
        }

        logger.info("Publishing account status message variables: " + variables);

        workflowMessages.publish(ACCOUNT_STATUS, exchange.getProperty(CORRELATION_ID, String.class), variables);
    }
}
