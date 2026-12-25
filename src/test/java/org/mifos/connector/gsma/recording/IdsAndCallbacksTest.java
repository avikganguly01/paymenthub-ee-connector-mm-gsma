package org.mifos.connector.gsma.recording;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

import com.github.tomakehurst.wiremock.verification.LoggedRequest;
import io.grpc.Status;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mifos.connector.common.worker.WorkerHarness.Message;
import org.mifos.connector.common.worker.WorkerHarness.Outcome;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.RestClient;

@ExtendWith(OutputCaptureExtension.class)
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

    private void get(String path, String... correlationId) {
        RestClient.create().get().uri(URI.create("http://localhost:" + port + path))
                .headers(headers -> headers.addAll("X-CorrelationID", List.of(correlationId))).retrieve().toBodilessEntity();
    }

    private static List<String> idsSent() {
        return requests(PROVIDER).stream().filter(request -> request.getMethod().value().equals("POST"))
                .map(request -> request.getHeader("X-CorrelationID")).toList();
    }

    @Test
    void aLinkCarriesTheTransactionId() {
        answer(PROVIDER, 202, state(PENDING));

        run("createAccountLink", job());
        run("createAccountLink", job());

        assertThat(requests(PROVIDER)).extracting(request -> request.getHeader("X-CorrelationID")).containsExactly(transactionId,
                transactionId);
    }

    /** With the transaction's, a payment by the same workflow would count as a repeat of the quote. */
    @Test
    void aQuoteHasItsOwnIdOnEveryTry() {
        answer(PROVIDER, 201, "{\"quotationReference\":\"quote-1\",\"quotes\":[{\"quoteId\":\"q-1\"}]}");

        run("quote-gsma-payer", job());
        run("quote-gsma-payer", job());

        assertThat(idsSent()).hasSize(2).containsOnly(idsSent().getFirst()).doesNotContain(transactionId);
        assertThat(ZEEBE.messages()).hasSize(2).containsOnly(ZEEBE.messages().getFirst());
    }

    /** Never the payment's own: the provider would answer with the payment. */
    @Test
    void aReversalHasTheCallersIdOrOneMadeFromThePayments() {
        answer(PROVIDER, "/mm/responses/.*", 200, "{\"link\":\"transactions/ref-1\"}");
        answer(PROVIDER, "/mm/transactions/ref-1", 200, "{\"transactionReference\":\"ref-1\"}");
        answer(PROVIDER, "/mm/transactions/ref-1/reversals", 201, "{\"transactionReference\":\"ref-2\"}");

        get("/transaction/reverse/client-1", "id-1");
        get("/transaction/reverse/client-1");
        get("/transaction/reverse/client-1", "client-1");

        assertThat(idsSent()).containsExactly("id-1", "28224c5e-8419-3032-876d-2f93befc0410", "28224c5e-8419-3032-876d-2f93befc0410");
    }

    @Test
    void anAuthorizationCodeHasTheCallersIdOrANewOne() {
        answer(PROVIDER, 201, "{\"authorisationCode\":\"code-1\"}");

        get("/account/authcode/MSISDN/1", "id-1");
        get("/account/authcode/MSISDN/1");
        get("/account/authcode/MSISDN/1");

        assertThat(idsSent()).hasSize(3).doesNotHaveDuplicates().startsWith("id-1").doesNotContainNull();
    }

    private HttpResponse<String> post(String path, String body, String... headers) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body));
        if (headers.length > 0) {
            request.headers(headers);
        }
        return HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build().send(request.build(),
                HttpResponse.BodyHandlers.ofString());
    }

    @ParameterizedTest
    @CsvSource({ "/bills/payment, 202", "/links, 202", "/account/debitmandate/msisdn/1, 202", "/bills/payment, 500", "/links, 500",
            "/account/debitmandate/msisdn/1, 500" })
    void theCallerIsToldTheIdForARepeat(String path, int status) throws Exception {
        answer(PROVIDER, status, state(PENDING));

        HttpResponse<String> given = post(path, CHANNEL_REQUEST, "X-CorrelationID", "id-1");
        HttpResponse<String> made = post(path, CHANNEL_REQUEST);
        post(path, CHANNEL_REQUEST);

        assertThat(given.statusCode()).isEqualTo(status);
        assertThat(given.headers().allValues("X-CorrelationID")).containsExactly("id-1");
        assertThat(idsSent()).hasSize(3).doesNotHaveDuplicates().startsWith("id-1",
                made.headers().firstValue("X-CorrelationID").orElseThrow());
    }

    @Test
    void aRequestWithoutAnAmountIsNotSent(CapturedOutput log) throws Exception {
        for (String path : List.of("/bills/payment", "/account/debitmandate/msisdn/1")) {
            HttpResponse<String> response = post(path, CHANNEL_REQUEST.replace("100.10", ""));

            assertThat(response.statusCode()).isEqualTo(500);
            assertThat(response.body()).isEmpty();
        }
        assertThat(received()).isEmpty();
        assertThat(log.getOut()).contains(" failed: The request has no amount").doesNotContain("27710101999");
    }

    @ParameterizedTest
    @ValueSource(strings = { "{\"payer\":Jane", "{\"payer\":{\"partyIdInfo\":{\"partyIdType\":\"Jane\"}}}" })
    void anUnreadableRequestIsNotRepeated(String body, CapturedOutput log) throws Exception {
        for (String path : List.of("/bills/payment", "/links", "/account/debitmandate/msisdn/1")) {
            assertThat(post(path, body).body()).doesNotContain("Jane");
        }
        assertThat(received()).isEmpty();
        assertThat(log.getAll()).doesNotContain("Jane");
    }

    @Test
    void anIdOfAnotherRequestGivesNoCode() {
        answer(PROVIDER, 201, "{\"transactionReference\":\"ref-1\"}");

        assertThatThrownBy(() -> get("/account/authcode/MSISDN/1", "id-1")).isInstanceOf(HttpServerErrorException.class);
    }

    @Test
    void aFailureIsOneLineInTheLog(CapturedOutput log) {
        answer(PROVIDER, 404, "{}");
        assertThatThrownBy(() -> get("/transaction/reverse/client-1")).isInstanceOf(HttpClientErrorException.NotFound.class);
        noAnswer(PROVIDER, ".*");
        assertThatThrownBy(() -> get("/transaction/reverse/client-1%0Amore")).isInstanceOf(HttpServerErrorException.class);

        assertThat(log.getOut().lines()).anyMatch(line -> line.endsWith("the provider answered HTTP 404"))
                .anyMatch(line -> line.contains(" failed: No answer from the provider") && line.contains("client-1 more"));
    }

    @Test
    void theIdOfAReversedPaymentIsEncoded() {
        answer(PROVIDER, 404, "{}");

        assertThatThrownBy(() -> get("/transaction/reverse/client-1%3Fmore")).isInstanceOf(HttpClientErrorException.NotFound.class);

        assertThat(requests(PROVIDER)).extracting(LoggedRequest::getUrl).containsExactly("/mm/responses/client-1%3Fmore");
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
    @ValueSource(strings = { "billsPayment", "createAccountLink", "quote-gsma-payer", "transactionResponse" })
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
