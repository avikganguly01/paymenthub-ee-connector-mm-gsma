package org.mifos.connector.gsma.account;

import static org.mifos.connector.common.worker.StepHandler.moneyStep;
import static org.mifos.connector.common.worker.StepHandler.step;
import static org.mifos.connector.gsma.zeebe.ZeebeExpressionVariables.BILLS_STATUS_ERROR;

import io.camunda.zeebe.client.ZeebeClient;
import jakarta.annotation.PostConstruct;
import java.util.Map;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class BillsWorkers {

    @Autowired
    private ZeebeClient zeebeClient;

    @Autowired
    private BillService bills;

    @Value("${zeebe.client.evenly-allocated-max-jobs}")
    private int workerMaxJobs;

    @PostConstruct
    public void setupWorkers() {
        zeebeClient.newWorker().jobType("billsPayment").handler(moneyStep(bills::payment, bills::paymentFailed)).name("billsPayment")
                .maxJobsActive(workerMaxJobs).open();
        zeebeClient.newWorker().jobType("validateBill").handler(step(bills::validate, variables -> Map.of(BILLS_STATUS_ERROR, true)))
                .name("validateBill").maxJobsActive(workerMaxJobs).open();
    }
}
