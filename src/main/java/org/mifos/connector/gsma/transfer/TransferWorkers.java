package org.mifos.connector.gsma.transfer;

import static org.mifos.connector.common.worker.StepHandler.moneyStep;

import io.camunda.zeebe.client.ZeebeClient;
import jakarta.annotation.PostConstruct;
import org.mifos.connector.common.worker.Step;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class TransferWorkers {

    @Autowired
    private ZeebeClient zeebeClient;

    @Autowired
    private TransferService transfers;

    @Value("${zeebe.client.evenly-allocated-max-jobs}")
    private int workerMaxJobs;

    @PostConstruct
    public void setupWorkers() {
        open("initiateTransfer", transfers::transfer);
        open("initiateIntTransfer", transfers::internationalTransfer);
        open("initiatePayeeDeposit", transfers::payeeDeposit);
    }

    private void open(String jobType, Step deposit) {
        zeebeClient.newWorker().jobType(jobType).handler(moneyStep(deposit, transfers::failed)).name(jobType).maxJobsActive(workerMaxJobs)
                .open();
    }
}
