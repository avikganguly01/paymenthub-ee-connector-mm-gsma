package org.mifos.connector.gsma.zeebe;

import io.camunda.zeebe.client.ZeebeClient;
import java.util.HashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class ZeebeProcessStarter {

    private static final Logger logger = LoggerFactory.getLogger(ZeebeProcessStarter.class);

    @Autowired
    private ZeebeClient zeebeClient;

    public void startZeebeWorkflow(String workflowId, Map<String, Object> extraVariables) {
        Map<String, Object> variables = new HashMap<>();
        variables.putAll(extraVariables);

        zeebeClient.newCreateInstanceCommand().bpmnProcessId(workflowId).latestVersion().variables(variables).send().join();

        logger.info("zeebee workflow instance from process {} started", workflowId);
    }
}
