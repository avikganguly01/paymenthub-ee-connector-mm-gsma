package org.mifos.connector.gsma.response;

import static org.mifos.connector.common.worker.StepHandler.step;
import static org.mifos.connector.gsma.camel.config.CamelProperties.TRANSACTION_ID;
import static org.mifos.connector.gsma.camel.config.CamelProperties.TRANSACTION_OBJECT;
import static org.mifos.connector.gsma.camel.config.CamelProperties.TRANSACTION_OBJECT_AVAILABLE;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.camunda.zeebe.client.ZeebeClient;
import jakarta.annotation.PostConstruct;
import java.util.Map;
import java.util.Optional;
import org.mifos.connector.common.gsma.dto.GSMATransaction;
import org.mifos.connector.common.worker.JobVariables;
import org.mifos.connector.gsma.provider.ProviderClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class TransactionResponseWorker {

    @Autowired
    private ZeebeClient zeebeClient;

    @Autowired
    private ProviderClient provider;

    @Autowired
    private ObjectMapper objectMapper;

    @Value("${zeebe.client.evenly-allocated-max-jobs}")
    private int workerMaxJobs;

    @PostConstruct
    public void setupWorkers() {
        zeebeClient.newWorker().jobType("transactionResponse")
                .handler(step(this::transaction, variables -> Map.of(TRANSACTION_OBJECT_AVAILABLE, false))).name("transactionResponse")
                .maxJobsActive(workerMaxJobs).open();
    }

    private Map<String, Object> transaction(Map<String, Object> variables) throws JsonProcessingException {
        Optional<String> transaction = provider.firstAnswer(JobVariables.requiredAsText(variables, TRANSACTION_ID));
        if (transaction.isEmpty()) {
            return Map.of(TRANSACTION_OBJECT_AVAILABLE, false);
        }
        return Map.of(TRANSACTION_OBJECT_AVAILABLE, true, TRANSACTION_OBJECT,
                objectMapper.readValue(transaction.get(), GSMATransaction.class).toString());
    }

}
