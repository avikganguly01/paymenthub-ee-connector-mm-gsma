package org.mifos.connector.gsma.transfer;

import static org.mifos.connector.common.worker.StepHandler.step;

import io.camunda.zeebe.client.ZeebeClient;
import jakarta.annotation.PostConstruct;
import org.mifos.connector.gsma.account.QuoteService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class QuotesWorkers {

    @Autowired
    private ZeebeClient zeebeClient;

    @Autowired
    private QuoteService quotes;

    @Value("${zeebe.client.evenly-allocated-max-jobs}")
    private int workerMaxJobs;

    @PostConstruct
    public void setupWorkers() {
        zeebeClient.newWorker().jobType("quote-gsma-payer").handler(step(quotes::quote, quotes::failed)).name("quote-gsma-payer")
                .maxJobsActive(workerMaxJobs).open();
    }

}
