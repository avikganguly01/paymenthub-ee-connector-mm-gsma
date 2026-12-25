package org.mifos.connector.gsma.account;

import static org.mifos.connector.gsma.camel.config.CamelProperties.ERROR_INFORMATION;
import static org.mifos.connector.gsma.camel.config.CamelProperties.LINK_REFERENCE;
import static org.mifos.connector.gsma.camel.config.CamelProperties.TRANSACTION_CORRELATION_ID;
import static org.mifos.connector.gsma.zeebe.ZeebeExpressionVariables.LINK_CREATE_FAILED;
import static org.mifos.connector.gsma.zeebe.ZeebeMessages.LINK_RESPONSE;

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
public class LinksResponseProcessor implements Processor {

    @Autowired
    private WorkflowMessages workflowMessages;

    private Logger logger = LoggerFactory.getLogger(this.getClass());

    @Override
    public void process(Exchange exchange) throws Exception {

        Map<String, Object> variables = new HashMap<>();

        Object didLinkCreateFail = exchange.getProperty(LINK_CREATE_FAILED);
        if (didLinkCreateFail != null && (boolean) didLinkCreateFail) {
            variables.put(ERROR_INFORMATION, exchange.getProperty(ERROR_INFORMATION, String.class));
            variables.put(LINK_CREATE_FAILED, true);
        } else {
            variables.put(LINK_REFERENCE, exchange.getProperty(LINK_REFERENCE, String.class));
            variables.put(LINK_CREATE_FAILED, false);
        }

        logger.info("Publishing link response message variables: " + variables);

        // null after a POST /links, which no workflow waits for: the publish then fails
        workflowMessages.publish(LINK_RESPONSE, exchange.getProperty(TRANSACTION_CORRELATION_ID, String.class), variables);
    }
}
