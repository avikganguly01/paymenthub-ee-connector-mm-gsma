package org.mifos.connector.gsma.state;

import static org.mifos.connector.common.worker.StepHandler.step;

import io.camunda.zeebe.client.ZeebeClient;
import jakarta.annotation.PostConstruct;
import org.mifos.connector.gsma.transfer.TransferService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class TransactionStateWorker {

    @Autowired
    private ZeebeClient zeebeClient;

    @Autowired
    private TransferService transfers;

    @Value("${zeebe.client.evenly-allocated-max-jobs}")
    private int workerMaxJobs;

    @PostConstruct
    public void setupWorkers() {
        // no failure branch: a check that can't be made says nothing about the transfer
        zeebeClient.newWorker().jobType("transactionState").handler(step(transfers::checkState, null)).name("transactionState")
                .maxJobsActive(workerMaxJobs).open();
    }
}
