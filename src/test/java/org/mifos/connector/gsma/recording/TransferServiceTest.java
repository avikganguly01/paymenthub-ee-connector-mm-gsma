package org.mifos.connector.gsma.recording;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.any;
import static com.github.tomakehurst.wiremock.client.WireMock.anyUrl;
import static com.github.tomakehurst.wiremock.stubbing.Scenario.STARTED;
import static org.assertj.core.api.Assertions.assertThat;

import com.github.tomakehurst.wiremock.client.ResponseDefinitionBuilder;
import com.github.tomakehurst.wiremock.http.Fault;
import io.grpc.Status;
import java.time.Duration;
import java.util.Map;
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

@ExtendWith(OutputCaptureExtension.class)
class TransferServiceTest extends GsmaRecording {

    private static final String PENDING = "\"status\":\"pending\"";
    private static final String REFUSED = "{\"responseCode\":\"01\",\"responseDescription\":\"Not valid for +27710202999\"}";

    @Value("${zeebe.client.max-execution-threads}")
    private int threads;

    /** As a workflow has it before the deposit. */
    private Map<String, Object> deposit(Object... more) {
        return with(job("payeeTenantId", "bluebank", "serverCorrelationId", null), more);
    }

    private void isTriedAgain(Outcome outcome) {
        assertThat(outcome.retriesLeft()).isEqualTo(2);
        assertThat(outcome.backoff()).isEqualTo(Duration.ofSeconds(10));
        assertThat(messages()).isEmpty();
    }

    private void isAnnounced(Map<String, Object> variables) {
        assertThat(messages()).containsExactly("transferResponse " + transactionId);
        assertThat(ZEEBE.messages().getFirst().variables()).isEqualTo(variables);
    }

    // The deposits

    @ParameterizedTest
    @ValueSource(strings = { "initiateTransfer", "initiateIntTransfer", "initiatePayeeDeposit" })
    void anAcceptedDepositIsAnnounced(String jobType) {
        answer(CHANNEL, 200, state(PENDING));

        Outcome outcome = ZEEBE.run(jobType, deposit());

        assertThat(outcome.completed()).containsEntry("serverCorrelationId", serverId).containsEntry("paymentTransferRetry", -1);
        isAnnounced(Map.of("transactionFailed", false));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
            400 | {"responseCode":"01","responseDescription":"The request isn't valid for this API"}
            400 | {"error":"Zeebe refused the request"}
            404 | {"responseCode":"01","responseDescription":"No such endpoint"}
            412 | {"responseCode":"01","responseDescription":"Process definition not found"}
            """)
    void aRefusedDepositFailsTheTransfer(int status, String body) {
        answer(CHANNEL, status, body);

        for (String jobType : new String[] { "initiateTransfer", "initiateIntTransfer", "initiatePayeeDeposit" }) {
            ZEEBE.clear();
            assertThat(ZEEBE.run(jobType, deposit()).completed()).containsEntry("paymentTransferRetry", -1);
            isAnnounced(Map.of("transactionFailed", true, "errorInformation", body));
        }
    }

    /** 406: channel can start the workflow and then fail to write its answer. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
            200 | {"status":"pending"}
            200 | {"serverCorrelationId":" ","status":"pending"}
            200 | {"serverCorrelationId":"s-1","status":"failed"}
            200 | <html>Welcome</html>
            302 | ``
            400 | {"errorCategory":"Validation","errorCode":"transactionExists","errorDescription":"This ID was used before"}
            401 | {"error":"invalid_token"}
            404 | <html>No route</html>
            404 | {"status":404,"error":"Not Found","path":"/channel/gsma/deposit"}
            406 | {"responseCode":"01","responseDescription":"The request isn't valid for this API"}
            409 | {"responseCode":"01","responseDescription":"Still being processed"}
            429 | {"error":"Too many requests"}
            500 | {"responseCode":"01","responseDescription":"The request failed; its outcome is unknown"}
            504 | {"error":"Zeebe didn't answer in time; the outcome is unknown"}
            """)
    void anUnclearDepositIsTriedAgain(int status, String body) {
        answer(CHANNEL, status, body);

        isTriedAgain(ZEEBE.run("initiateTransfer", deposit()));
    }

    @ParameterizedTest
    @ValueSource(strings = { "initiateTransfer", "initiateIntTransfer", "initiatePayeeDeposit" })
    void anUnclearDepositEndsWithAPerson(String jobType) {
        answer(CHANNEL, 504, "{\"error\":\"Zeebe didn't answer in time; the outcome is unknown\"}");

        Outcome outcome = run(jobType, deposit());

        assertThat(outcome.retriesLeft()).isZero();
        assertThat(outcome.message()).contains("HTTP 504", "look for the X-CorrelationID " + transactionId + " in ops-app",
                "Retry only if there is no payment");
        assertThat(messages()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = { "initiateTransfer", "initiateIntTransfer", "initiatePayeeDeposit" })
    void aLostAnswerIsNotPaidTwice(String jobType) {
        CHANNEL.stubFor(any(anyUrl()).inScenario("lost").whenScenarioStateIs(STARTED).willSetStateTo("paid")
                .willReturn(aResponse().withFault(Fault.EMPTY_RESPONSE)));
        CHANNEL.stubFor(any(anyUrl()).inScenario("lost").whenScenarioStateIs("paid").willReturn(replay()));

        Outcome lost = ZEEBE.run(jobType, deposit());
        isTriedAgain(lost);
        assertThat(lost.message()).contains(transactionId);
        assertThat(completed(jobType, deposit())).containsEntry("serverCorrelationId", serverId);

        isAnnounced(Map.of("transactionFailed", false));
        assertThat(requests(CHANNEL)).hasSize(2).allSatisfy(request -> {
            assertThat(request.getHeader("X-CorrelationID")).isEqualTo(transactionId);
            assertThat(describe(request)).isEqualTo(describe(requests(CHANNEL).getFirst()));
        });
    }

    private ResponseDefinitionBuilder replay() {
        return aResponse().withHeader("X-Idempotent-Replay", "true").withBody(state(PENDING));
    }

    @Test
    void aDepositThatIsAcceptedAfterARefusalStopsForAPerson() {
        answer(CHANNEL, 412, REFUSED);
        completed("initiateTransfer", deposit());
        answer(CHANNEL, 200, state(PENDING));
        ZEEBE.failMessages(Status.Code.ALREADY_EXISTS);

        Outcome outcome = ZEEBE.run("initiateTransfer", deposit());

        assertThat(outcome.retriesLeft()).isZero();
        assertThat(outcome.message()).contains("accepted the deposit " + transactionId, "told before that it failed", "ops-app");
    }

    @Test
    void anAcceptedDepositThatRunsAgainCompletes() {
        answer(CHANNEL, 200, state(PENDING));
        Map<String, Object> first = completed("initiateTransfer", deposit());
        CHANNEL.stubFor(any(anyUrl()).willReturn(replay()));
        ZEEBE.failMessages(Status.Code.ALREADY_EXISTS);

        assertThat(completed("initiateTransfer", deposit())).isEqualTo(first);
    }

    @Test
    void anInternationalTransferHasItsQuote() {
        answer(CHANNEL, 200, state(PENDING));

        run("initiateIntTransfer", deposit("quoteId", "q-1", "quoteReference", "quote-1"));

        assertThat(received()).containsExactly(
                "POST /channel/gsma/deposit\ncontent-type: application/json\nplatform-tenantid: bluebank" + sorted(GSMA_REQUEST
                        .replace("\"currencyPair\"", "\"quoteId\":\"q-1\",\"quotationReference\":\"quote-1\",\"currencyPair\"")));
    }

    @Test
    void thePayeesBankGetsTheConvertedAmount() {
        answer(CHANNEL, 200, state(PENDING));

        run("initiatePayeeDeposit", deposit("payeeTenantId", "greenbank"));

        assertThat(received())
                .containsExactly("POST /channel/gsma/deposit\ncontent-type: application/json\nplatform-tenantid: bluebank" + sorted("""
                        {"amount":"1800.50","currency":"ZAR","type":"transfer","requestingOrganisationTransactionReference":"%s",
                         "descriptionText":"Original Amount = 55.20, currency = EUR:::: Converted Amount = 1800.50, currency = ZAR",
                         "debitParty":[{"key":"msisdn","value":"+27710202999"}],"creditParty":[{"key":"accountid","value":"30330303"}],
                         "requestingLei":"greenbank","receivingLei":"bluebank"}""".formatted(transactionId)));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
            initiatePayeeDeposit | {"internationalTransferInformation":{}}                      | receivingLei
            initiatePayeeDeposit | {"internationalTransferInformation":{},"receivingLei":" "}   | receivingLei
            initiatePayeeDeposit | {"receivingLei":"bluebank"}                                  | internationalTransferInformation
            initiatePayeeDeposit | {"internationalTransferInformation":{},"receivingLei":"b"}   | receivingAmount
            initiatePayeeDeposit | {"internationalTransferInformation":{"receivingAmount":"","receivingCurrency":"ZAR"},"receivingLei":"b"} | receivingAmount
            initiatePayeeDeposit | {"internationalTransferInformation":{"receivingAmount":"1"},"receivingLei":"b"} | receivingCurrency
            initiateIntTransfer  | {"receivingLei":"bluebank"}                                  | internationalTransferInformation
            initiateIntTransfer  | {                                                            | readable
            initiatePayeeDeposit | null                                                         | readable
            transactionState     | {                                                            | readable
            """)
    void aRequestThatCannotWorkIsNotTriedAgain(String jobType, String request, String reason) {
        Outcome outcome = ZEEBE.run(jobType, deposit("gsmaChannelRequest", request));

        assertThat(outcome.retriesLeft()).isZero();
        assertThat(outcome.message()).contains("gsmaChannelRequest", reason);
        assertThat(received()).isEmpty();
        assertThat(messages()).isEmpty();
    }

    // The status check

    private Map<String, Object> check(String answer) {
        answer(CHANNEL, 200, answer);
        return ZEEBE.run("transactionState", job("paymentTransferRetry", 1)).completed();
    }

    @Test
    void aFailedStatusFailsTheTransfer() {
        assertThat(check(state("\"status\":\"failed\",\"error\":" + REFUSAL)))
                .isEqualTo(Map.of("paymentTransferRetry", 2, "statusAvailable", true, "transactionStatus", "failed"));

        isAnnounced(Map.of("transactionFailed", true, "errorInformation", "Not enough money"));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
            "status":"failed"                                              | No reason given
            "status":"failed","error":{"errorCode":"InsufficientFunds"}    | InsufficientFunds
            """)
    void aFailureWithoutADescriptionIsAnnouncedToo(String failed, String reason) {
        check(state(failed));

        isAnnounced(Map.of("transactionFailed", true, "errorInformation", reason));
    }

    @Test
    void aCompletedStatusIsPaid() {
        assertThat(check(state("\"status\":\"completed\"")))
                .isEqualTo(Map.of("paymentTransferRetry", 2, "statusAvailable", true, "transactionStatus", "completed"));

        assertThat(messages()).containsExactly("transfer-message " + transactionId, "transferResponse " + transactionId);
        assertThat(ZEEBE.messages()).extracting(Message::variables)
                .containsOnly(Map.of("transactionFailed", false, "transferState", "COMMITTED"));
    }

    @Test
    void aPendingStatusKeepsTheWorkflowWaiting() {
        assertThat(check(state(PENDING)))
                .isEqualTo(Map.of("paymentTransferRetry", 2, "statusAvailable", true, "transactionStatus", "pending"));

        assertThat(messages()).isEmpty();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
            200 | ``
            200 | {}
            302 | {"status":"completed"}
            404 | {"status":"failed"}
            500 | {"status":"completed"}
            """)
    void anOpenStatusKeepsTheWorkflowWaiting(int status, String body) {
        answer(CHANNEL, status, body);
        staysOpen(job("paymentTransferRetry", 1));

        noAnswer(CHANNEL, ".*");

        staysOpen(job("paymentTransferRetry", 1));
    }

    @ParameterizedTest
    @CsvSource({ ",", "''" })
    void withoutChannelsIdTheWorkflowKeepsWaiting(String serverCorrelationId) {
        staysOpen(job("paymentTransferRetry", 1, "serverCorrelationId", serverCorrelationId));

        assertThat(received()).isEmpty();
    }

    private void staysOpen(Map<String, Object> job) {
        assertThat(ZEEBE.run("transactionState", job).completed()).isEqualTo(Map.of("paymentTransferRetry", 2, "statusAvailable", false));
        assertThat(messages()).isEmpty();
    }

    @ParameterizedTest
    @CsvSource({ "transactionState, transfer-message", "initiateTransfer, transferResponse" })
    void aResultThatZeebeDoesNotTakeIsSentAgain(String jobType, String message) {
        answer(CHANNEL, 200, state("\"status\":\"completed\""));
        ZEEBE.failMessages(Status.Code.UNAVAILABLE);

        Outcome refused = ZEEBE.run(jobType, job());

        isTriedAgain(refused);
        assertThat(refused.message()).contains(message, transactionId, "UNAVAILABLE");
        completed(jobType, job());
        assertThat(messages()).contains(message + " " + transactionId);
    }

    // The account status

    @Test
    void theAccountStatusNeedsOnlyTheTransactionId() {
        assertThat(after("checkAccountStatus", Map.of("transactionId", transactionId)))
                .isEqualTo(Map.of("transactionId", transactionId, "payeeAccountStatusRetry", 0, "partyLookupFailed", false));
    }

    @Test
    void anAccountStatusThatCannotBeSentIsAFailedLookupOnTheLastTry() {
        ZEEBE.failMessages(Status.Code.UNAVAILABLE);
        isTriedAgain(ZEEBE.run("checkAccountStatus", job()));

        ZEEBE.failMessages(Status.Code.UNAVAILABLE);
        assertThat(after("checkAccountStatus", job())).containsEntry("partyLookupFailed", true).containsEntry("payeeAccountStatusRetry", 0)
                .containsKey("errorInformation");
    }

    // All of them

    @Test
    void whatChannelSaysStaysOutOfTheLogAndTheIncident(CapturedOutput log) {
        for (int status : new int[] { 200, 400, 500 }) {
            answer(CHANNEL, status, REFUSED);
            assertThat(String.valueOf(run("initiateTransfer", deposit()).message())).doesNotContain("27710202999");
            assertThat(String.valueOf(run("transactionState", job()).message())).doesNotContain("27710202999");
        }

        assertThat(log.getAll()).contains(transactionId).doesNotContain("27710202999");
    }

    @Test
    void theServiceFetchesNoMoreJobsThanItHasThreads() {
        assertThat(ZEEBE.jobTypes().stream().mapToInt(ZEEBE::maxJobsActive).sum()).isLessThanOrEqualTo(threads);
    }
}
