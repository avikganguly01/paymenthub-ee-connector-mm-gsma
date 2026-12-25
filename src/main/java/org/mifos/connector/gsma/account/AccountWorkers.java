package org.mifos.connector.gsma.account;

import static org.mifos.connector.common.worker.StepHandler.step;
import static org.mifos.connector.gsma.camel.config.CamelProperties.ERROR_INFORMATION;
import static org.mifos.connector.gsma.camel.config.CamelProperties.TRANSACTION_ID;
import static org.mifos.connector.gsma.zeebe.ZeebeExpressionVariables.PARTY_LOOKUP_FAILED;
import static org.mifos.connector.gsma.zeebe.ZeebeExpressionVariables.PAYEE_LOOKUP_RETRY_COUNT;
import static org.mifos.connector.gsma.zeebe.ZeebeMessages.ACCOUNT_STATUS;

import io.camunda.zeebe.client.ZeebeClient;
import jakarta.annotation.PostConstruct;
import java.util.Map;
import org.mifos.connector.common.worker.JobVariables;
import org.mifos.connector.gsma.zeebe.WorkflowMessages;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class AccountWorkers {

    @Autowired
    private ZeebeClient zeebeClient;

    @Autowired
    private WorkflowMessages workflowMessages;

    @Value("${zeebe.client.evenly-allocated-max-jobs}")
    private int workerMaxJobs;

    @PostConstruct
    public void setupWorkers() {
        // asks nobody: every account counts as found
        zeebeClient.newWorker().jobType("checkAccountStatus")
                .handler(step(variables -> announce(variables, Map.of(PARTY_LOOKUP_FAILED, false)),
                        variables -> announce(variables,
                                Map.of(PARTY_LOOKUP_FAILED, true, ERROR_INFORMATION, variables.get(ERROR_INFORMATION)))))
                .name("checkAccountStatus").maxJobsActive(workerMaxJobs).open();
    }

    private Map<String, Object> announce(Map<String, Object> variables, Map<String, Object> status) {
        workflowMessages.publish(ACCOUNT_STATUS, JobVariables.requiredAsText(variables, TRANSACTION_ID), status);
        return Map.of(PAYEE_LOOKUP_RETRY_COUNT, 1 + (Integer) variables.getOrDefault(PAYEE_LOOKUP_RETRY_COUNT, -1));
    }
}
