package org.mifos.connector.gsma.zeebe;

import io.camunda.zeebe.client.ZeebeClient;
import io.camunda.zeebe.client.api.command.ClientStatusException;
import io.grpc.Status;
import java.time.Duration;
import java.util.Map;
import org.mifos.connector.gsma.config.ZeebeProperties;
import org.springframework.stereotype.Component;

/**
 * Tells a waiting workflow about a result. Zeebe keeps the first message per transaction and name. A later one is
 * dropped, even with another result, and counts as sent.
 */
@Component
public class WorkflowMessages {

    private final ZeebeClient zeebeClient;
    private final Duration timeToLive;

    public WorkflowMessages(ZeebeClient zeebeClient, ZeebeProperties zeebeProperties) {
        this.zeebeClient = zeebeClient;
        this.timeToLive = Duration.ofMillis(zeebeProperties.client().ttl());
    }

    public void publish(String messageName, String transactionId, Map<String, Object> variables) {
        try {
            zeebeClient.newPublishMessageCommand().messageName(messageName).correlationKey(transactionId)
                    .messageId(transactionId + "-" + messageName).timeToLive(timeToLive).variables(variables).send().join();
        } catch (ClientStatusException refused) {
            if (refused.getStatusCode() != Status.Code.ALREADY_EXISTS) {
                throw refused;
            }
        }
    }
}
