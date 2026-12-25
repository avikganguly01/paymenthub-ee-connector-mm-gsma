package org.mifos.connector.gsma.recording;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import com.github.tomakehurst.wiremock.verification.LoggedRequest;
import io.grpc.Status;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mifos.connector.common.worker.WorkerHarness.Message;
import org.mifos.connector.common.worker.WorkerHarness.Outcome;
import org.springframework.beans.factory.annotation.Value;

class IdsAndCallbacksTest extends GsmaRecording {

    private static final String PENDING = "\"status\":\"pending\"";
    private static final String FAILED = "\"status\":\"failed\",\"error\":" + REFUSAL;

    @Value("${camel.server-port}")
    private int port;

    private int callBack(String path, String state) {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .header("Content-Type", "application/json").PUT(HttpRequest.BodyPublishers.ofString(state(state))).build();
        try {
            return HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()
                    .send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    // initiateIntTransfer and initiatePayeeDeposit share the request's route, but send nothing yet
    @Test
    void aDepositCarriesTheTransactionId() {
        answer(CHANNEL, 200, state(PENDING));

        run("initiateTransfer", job());
        run("initiateTransfer", job());

        assertThat(requests(CHANNEL)).extracting(request -> request.getHeader("X-CorrelationID")).containsExactly(transactionId,
                transactionId);
    }

    @Test
    void aLinkCarriesTheTransactionId() {
        answer(PROVIDER, 202, state(PENDING));

        run("createAccountLink", job());
        run("createAccountLink", job());

        assertThat(requests(PROVIDER)).extracting(request -> request.getHeader("X-CorrelationID")).containsExactly(transactionId,
                transactionId);
    }

    @ParameterizedTest
    @CsvSource({ "billsPayment, /bills/payment/callback/", "createAccountLink, /links/callback/" })
    void theCallbackAddressEndsInOurId(String jobType, String path) {
        run(jobType, job());

        assertThat(requests(PROVIDER)).extracting(request -> request.getHeader("X-Callback-URL"))
                .containsExactly("https://gsma.example" + path + transactionId);
    }

    @Test
    void theStepThatSendsATransferKeepsChannelsId() {
        answer(CHANNEL, 200, state(PENDING));

        assertThat(completed("initiateTransfer", job("serverCorrelationId", null))).containsEntry("serverCorrelationId", serverId);
    }

    @Test
    void theStepThatPaysABillKeepsTheProvidersId() {
        answer(PROVIDER, 200, state(PENDING));

        assertThat(completed("billsPayment", job("serverCorrelationId", null))).containsEntry("serverCorrelationId", serverId);
    }

    @Test
    void theStatusCheckIsNotGivenTheIdOfALink() {
        answer(PROVIDER, 202, state(PENDING));

        assertThat(completed("createAccountLink", job("serverCorrelationId", null))).doesNotContainKey("serverCorrelationId");
    }

    @ParameterizedTest
    @ValueSource(strings = { "billsPayment", "createAccountLink" })
    void withoutATransactionIdNothingIsSent(String jobType) {
        run(jobType, job("transactionId", null));

        assertThat(received()).isEmpty();
    }

    @Test
    void aTransferWhoseMessageIsRefusedRunsAgainWithTheSameId() {
        answer(CHANNEL, 200, state(PENDING));
        ZEEBE.failMessages(Status.Code.UNAVAILABLE);

        Outcome refused = ZEEBE.run("initiateTransfer", job());
        completed("initiateTransfer", job());

        assertThat(refused.retriesLeft()).isEqualTo(2);
        assertThat(requests(CHANNEL)).extracting(request -> request.getHeader("X-CorrelationID")).containsExactly(transactionId,
                transactionId);
    }

    @ParameterizedTest
    @CsvSource({ "/bills/payment/callback/, transferResponse", "/links/callback/, linkResponse" })
    void aCallbackNeedsNothingFromTheCopyThatSent(String path, String message) {
        answer(PROVIDER, "/mm/responses/" + transactionId, 200, "{\"link\":\"links/l-1\"}");
        answer(PROVIDER, "/mm/links/l-1", 200, "{\"linkReference\":\"link-1\"}");

        assertThat(callBack(path + transactionId, "\"status\":\"completed\"")).isEqualTo(200);
        assertThat(messages()).contains(message + " " + transactionId);
    }

    @ParameterizedTest
    @ValueSource(strings = { "/bills/payment/callback/", "/links/callback/" })
    void anIdThatIsNotOursIsRefused(String path) {
        assertThat(callBack(path + transactionId + "%3Fmore", "\"status\":\"completed\"")).isEqualTo(500);
        assertThat(requests(TOKENS)).extracting(LoggedRequest::getUrl).isEmpty();
        assertThat(received()).isEmpty();
        assertThat(messages()).isEmpty();
    }

    @Test
    void aRepeatedCallbackIsFine() {
        ZEEBE.failMessages(Status.Code.ALREADY_EXISTS);

        assertThat(callBack("/bills/payment/callback/" + transactionId, FAILED)).isEqualTo(200);
    }

    @Test
    void aCallbackWaitsForTheWorkflow() {
        callBack("/bills/payment/callback/" + transactionId, FAILED);

        assertThat(ZEEBE.messages()).extracting(Message::messageId, Message::timeToLive)
                .containsExactly(tuple(transactionId + "-transferResponse", Duration.ofMinutes(15)));
    }

    @Test
    void theStatusCheckReadsTheIdFromTheWorkflow() {
        run("transactionState", job("serverCorrelationId", null));
        assertThat(received()).isEmpty();

        run("transactionState", job("serverCorrelationId", "s-1"));
        assertThat(requests(CHANNEL)).extracting(LoggedRequest::getUrl).containsExactly("/channel/requeststates/s-1");
    }
}
