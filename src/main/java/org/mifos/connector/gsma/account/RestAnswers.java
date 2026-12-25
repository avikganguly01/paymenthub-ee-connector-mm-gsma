package org.mifos.connector.gsma.account;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.function.BiConsumer;
import org.apache.camel.Exchange;
import org.apache.camel.Message;
import org.mifos.connector.common.gsma.dto.RequestStateDTO;
import org.mifos.connector.common.worker.CannotRetryException;
import org.mifos.connector.common.worker.TryAgainException;
import org.mifos.connector.gsma.provider.ProviderClient.Answer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.util.Assert;
import org.springframework.util.StringUtils;
import org.springframework.web.client.RestClientResponseException;

/** What the REST paths answer. */
final class RestAnswers {

    private static final Logger logger = LoggerFactory.getLogger(RestAnswers.class);

    @FunctionalInterface
    interface Request {

        Answer send(String correlationId) throws Exception;
    }

    private RestAnswers() {}

    static String requestHeader(Exchange exchange, String name) {
        return exchange.getIn().getHeader(name, String.class);
    }

    /** An error of the provider is passed on with its status and body. */
    static void answer(Exchange exchange, Callable<Answer> call) {
        Message message = exchange.getMessage();
        int status;
        String contentType = "application/json";
        String body;
        try {
            Answer answer = call.call();
            status = answer.status();
            body = answer.json();
        } catch (Exception failure) {
            if (failure.getCause() instanceof RestClientResponseException error) {
                status = error.getStatusCode().value();
                contentType = error.getResponseHeaders().getFirst(Exchange.CONTENT_TYPE);
                body = error.getResponseBodyAsString();
                logger.warn("{} failed: the provider answered HTTP {}", exchange.getFromEndpoint(), status);
            } else {
                // only the texts we write ourselves, on one line
                boolean ours = failure instanceof TryAgainException || failure instanceof CannotRetryException;
                logger.warn("{} failed: {}", exchange.getFromEndpoint(),
                        ours ? failure.getMessage().replaceAll("\\v", " ") : failure.getClass().getSimpleName());
                status = 500;
                body = null;
            }
        }
        message.removeHeaders("*");
        message.setHeader(Exchange.HTTP_RESPONSE_CODE, status);
        message.setHeader(Exchange.CONTENT_TYPE, contentType);
        message.setBody(body);
    }

    /** Sends the caller's X-CorrelationID, or a new one, and tells the caller which: a repeat with it is safe. */
    static void answerWithId(Exchange exchange, Request request) {
        String given = requestHeader(exchange, "X-CorrelationID");
        String correlationId = StringUtils.hasText(given) ? given : UUID.randomUUID().toString();
        answer(exchange, () -> request.send(correlationId));
        exchange.getMessage().setHeader("X-CorrelationID", correlationId);
    }

    /** Hands the provider's callback on. Whatever goes wrong with it is a 500. */
    static void answerCallback(Exchange exchange, ObjectMapper json, BiConsumer<String, RequestStateDTO> receiver) {
        RequestStateDTO state = PaymentRequest.read(json, exchange.getIn().getBody(String.class), RequestStateDTO.class);
        String id = requestHeader(exchange, "id");
        answer(exchange, () -> {
            // our IDs have only these
            Assert.isTrue(id.matches("[\\w-]+"), "Not one of our IDs");
            receiver.accept(id, state);
            return new Answer(true, 200, null, null);
        });
        if (status(exchange) != 200) {
            exchange.getMessage().setHeader(Exchange.HTTP_RESPONSE_CODE, 500);
        }
        dropErrorBody(exchange);
    }

    /** Of the provider's error the caller gets only the status. */
    static void dropErrorBody(Exchange exchange) {
        if (status(exchange) >= 300) {
            exchange.getMessage().setBody(null);
        }
    }

    private static int status(Exchange exchange) {
        return exchange.getMessage().getHeader(Exchange.HTTP_RESPONSE_CODE, Integer.class);
    }
}
