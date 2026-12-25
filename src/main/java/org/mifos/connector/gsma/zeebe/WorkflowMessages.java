package org.mifos.connector.gsma.zeebe;

import static org.mifos.connector.gsma.camel.config.CamelProperties.ERROR_INFORMATION;
import static org.mifos.connector.gsma.zeebe.ZeebeExpressionVariables.TRANSACTION_FAILED;
import static org.mifos.connector.gsma.zeebe.ZeebeExpressionVariables.TRANSFER_STATE;
import static org.mifos.connector.gsma.zeebe.ZeebeMessages.TRANSFER_MESSAGE;
import static org.mifos.connector.gsma.zeebe.ZeebeMessages.TRANSFER_RESPONSE;

import io.camunda.zeebe.client.ZeebeClient;
import io.camunda.zeebe.client.api.command.ClientStatusException;
import io.grpc.Status;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;
import org.mifos.connector.common.gsma.dto.ErrorDTO;
import org.mifos.connector.common.worker.TryAgainException;
import org.mifos.connector.gsma.config.ZeebeProperties;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

/**
 * Tells a waiting workflow about a result. While the first message per transaction and name lives, Zeebe drops a later
 * one, even with another result, and it counts as sent.
 */
@Component
public class WorkflowMessages {

    private final ZeebeClient zeebeClient;
    private final Duration timeToLive;

    public WorkflowMessages(ZeebeClient zeebeClient, ZeebeProperties zeebeProperties) {
        this.zeebeClient = zeebeClient;
        this.timeToLive = Duration.ofMillis(zeebeProperties.client().ttl());
    }

    /** A transfer or a bill is paid. */
    public void paid(String transactionId) {
        Map<String, Object> paid = Map.of(TRANSFER_STATE, "COMMITTED", TRANSACTION_FAILED, false);
        publish(TRANSFER_MESSAGE, transactionId, paid);
        publish(TRANSFER_RESPONSE, transactionId, paid);
    }

    public void notPaid(String transactionId, Object reason) {
        publish(TRANSFER_RESPONSE, transactionId, Map.of(TRANSACTION_FAILED, true, ERROR_INFORMATION, reason));
    }

    /** The error's description, or else its code. */
    public static String reason(ErrorDTO error) {
        return Optional.ofNullable(error)
                .flatMap(given -> Stream.of(given.getErrorDescription(), given.getErrorCode()).filter(StringUtils::hasText).findFirst())
                .orElse("No reason given");
    }

    /** False: Zeebe already has a message with this name for the transaction, and keeps that one. */
    @SuppressWarnings("checkstyle:AvoidHidingCauseException") // it is set with initCause
    public boolean publish(String messageName, String transactionId, Map<String, Object> variables) {
        try {
            zeebeClient.newPublishMessageCommand().messageName(messageName).correlationKey(transactionId)
                    .messageId(transactionId + "-" + messageName).timeToLive(timeToLive).variables(variables).send().join();
            return true;
        } catch (ClientStatusException refused) {
            if (refused.getStatusCode() == Status.Code.ALREADY_EXISTS) {
                return false;
            }
            TryAgainException notSent = new TryAgainException(
                    "Zeebe did not take the message " + messageName + " for " + transactionId + ": " + refused.getStatusCode());
            notSent.initCause(refused);
            throw notSent;
        }
    }
}
