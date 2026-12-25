package org.mifos.connector.gsma.account;

import static org.mifos.connector.common.worker.StepHandler.moneyStep;
import static org.mifos.connector.gsma.camel.config.CamelProperties.MANDATE_CREATE_FAILED;

import io.camunda.zeebe.client.ZeebeClient;
import jakarta.annotation.PostConstruct;
import java.util.Map;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class DebitMandateWorkers {

    @Autowired
    private ZeebeClient zeebeClient;

    @Autowired
    private MandateService mandates;

    @Value("${zeebe.client.evenly-allocated-max-jobs}")
    private int workerMaxJobs;

    @PostConstruct
    public void setupWorkers() {
        zeebeClient.newWorker().jobType("createDebitMandate")
                .handler(moneyStep(mandates::mandate, variables -> Map.of(MANDATE_CREATE_FAILED, true))).name("createDebitMandate")
                .maxJobsActive(workerMaxJobs).open();
    }
}
