package org.mifos.connector.gsma.account;

import static org.mifos.connector.common.worker.StepHandler.moneyStep;

import io.camunda.zeebe.client.ZeebeClient;
import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class LinksWorkers {

    @Autowired
    private ZeebeClient zeebeClient;

    @Autowired
    private LinkService links;

    @Value("${zeebe.client.evenly-allocated-max-jobs}")
    private int workerMaxJobs;

    @PostConstruct
    public void setupWorkers() {
        zeebeClient.newWorker().jobType("createAccountLink").handler(moneyStep(links::link, links::linkFailed)).name("createAccountLink")
                .maxJobsActive(workerMaxJobs).open();
    }
}
