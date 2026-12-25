package org.mifos.connector.gsma.recording;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.anyUrl;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.stubbing.Scenario.STARTED;
import static org.assertj.core.api.Assertions.assertThat;

import com.github.tomakehurst.wiremock.http.Fault;
import io.grpc.Status;
import java.time.Duration;
import java.util.Map;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mifos.connector.common.gsma.dto.RequestStateDTO;
import org.mifos.connector.common.worker.WorkerHarness.Message;
import org.mifos.connector.common.worker.WorkerHarness.Outcome;
import org.mifos.connector.gsma.account.LinkService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

/** Bills, links and mandates: what the workflow is told about the provider's answers. */
@ExtendWith(OutputCaptureExtension.class)
class ProviderStepsTest extends GsmaRecording {

    private static final String PENDING = "\"status\":\"pending\"";
    private static final String DUPLICATE = "{\"errorCategory\":\"BusinessRule\",\"errorCode\":\"DuplicateRequest\"}";
    private static final String PAYMENT = "{\"serviceProviderPaymentReference\":\"payment-1\"}";
    private static final String LINK = "{\"linkReference\":\"link-1\",\"status\":\"active\"}";
    private static final String MANDATE = "{\"mandateReference\":\"mandate-1\"}";

    @Autowired
    private LinkService links;

    private Outcome run(String jobType) {
        return ZEEBE.run(jobType, job("serverCorrelationId", null));
    }

    /** What the provider knows of this transaction. */
    private void store(String link, String result) {
        answer(PROVIDER, "/mm/responses/" + transactionId, 200, "{\"link\":\"" + link + "\"}");
        answer(PROVIDER, "/mm/" + link, 200, result);
    }

    private void isTriedAgain(Outcome outcome) {
        assertThat(outcome.retriesLeft()).isEqualTo(2);
        assertThat(outcome.backoff()).isEqualTo(Duration.ofSeconds(10));
        assertThat(messages()).isEmpty();
    }

    private void isAnnouncedAsPaid() {
        assertThat(messages()).containsExactly("transfer-message " + transactionId, "transferResponse " + transactionId);
        assertThat(ZEEBE.messages()).extracting(Message::variables)
                .containsOnly(Map.of("transactionFailed", false, "transferState", "COMMITTED"));
    }

    private void isAnnounced(String message, Map<String, Object> variables) {
        assertThat(messages()).containsExactly(message + " " + transactionId);
        assertThat(ZEEBE.messages().getFirst().variables()).isEqualTo(variables);
    }

    // Bills

    @ParameterizedTest
    @ValueSource(ints = { 200, 201, 202 })
    void anAcceptedBillWaitsForTheCallback(int status) {
        answer(PROVIDER, status, state(PENDING));

        assertThat(run("billsPayment").completed()).isEqualTo(Map.of("serverCorrelationId", serverId, "paymentTransferRetry", -1));
        assertThat(messages()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = { PAYMENT, "{\"transactionStatus\":\"completed\"}", "{\"billPaymentStatus\":\"Paid\"}",
            "{\"amountPaid\":\"10\"}", "{\"serviceProviderPaymentReference\":\"p\",\"billPaymentStatus\":null}" })
    void aBillPaidAtOnceIsAnnounced(String payment) {
        answer(PROVIDER, 201, payment);

        assertThat(run("billsPayment").completed()).isEqualTo(Map.of("paymentTransferRetry", -1));
        isAnnouncedAsPaid();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
            {"transactionStatus":"failed"}
            {"transactionStatus":"completed","billPaymentStatus":"unpaid"}
            {"transactionStatus":"pending","billPaymentStatus":"failed"}
            {"amountPaid":"10","status":"Rejected"}
            {"amountPaid":"10","errorCode":"x"}
            {"amountPaid":"10","billPaymentStatus":{"code":"failed"}}
            {"message":"x"}
            {"linkReference":"link-1"}
            """)
    void aBillThatSaysItFailedIsNotPaid(String payment) {
        answer(PROVIDER, 201, payment);

        isTriedAgain(run("billsPayment"));
    }

    @ParameterizedTest
    @ValueSource(strings = { "{\"transactionStatus\":\"pending\"}", "{\"status\":\"Pending\"}",
            "{\"transactionStatus\":\"completed\",\"billPaymentStatus\":\"Pending\"}" })
    void aBillThatSaysItIsPendingWaitsForTheCallback(String payment) {
        answer(PROVIDER, 201, payment);

        assertThat(run("billsPayment").completed()).isEqualTo(Map.of("paymentTransferRetry", -1));
        assertThat(messages()).isEmpty();
    }

    @Test
    void aRefusedBillFailsTheTransfer() {
        answer(PROVIDER, 400, REFUSAL);
        answer(PROVIDER, "/mm/responses/.*", 404, "{}");

        assertThat(run("billsPayment").completed())
                .isEqualTo(Map.of("errorCode", "InsufficientFunds", "errorInformation", "Not enough money"));
        isAnnounced("transferResponse", Map.of("transactionFailed", true, "errorInformation", "Not enough money"));
    }

    /** The provider makes one payment per ID, and the answer to the first request gets lost. */
    @ParameterizedTest
    @ValueSource(strings = { DUPLICATE, REFUSAL })
    void aDuplicateIsTheFirstAnswer(String second) {
        PROVIDER.stubFor(post(anyUrl()).inScenario("lost").whenScenarioStateIs(STARTED).willSetStateTo("paid")
                .willReturn(aResponse().withFault(Fault.EMPTY_RESPONSE)));
        PROVIDER.stubFor(
                post(anyUrl()).inScenario("lost").whenScenarioStateIs("paid").willReturn(aResponse().withStatus(400).withBody(second)));
        store("payments/payment-1", PAYMENT);

        isTriedAgain(run("billsPayment"));
        assertThat(run("billsPayment").completed()).isEqualTo(Map.of("paymentTransferRetry", -1));

        isAnnouncedAsPaid();
        assertThat(requests(PROVIDER)).filteredOn(request -> request.getMethod().value().equals("POST")).hasSize(2)
                .allSatisfy(request -> assertThat(request.getHeader("X-CorrelationID")).isEqualTo(transactionId));
    }

    @Test
    void aDuplicateWithoutAResultWaitsForTheCallback() {
        answer(PROVIDER, 400, DUPLICATE);
        answer(PROVIDER, "/mm/responses/.*", 404, "{}");

        assertThat(run("billsPayment").completed()).isEqualTo(Map.of("paymentTransferRetry", -1));

        store("requeststates/s-1", state(PENDING));
        assertThat(run("billsPayment").completed()).isEqualTo(Map.of("serverCorrelationId", serverId, "paymentTransferRetry", -1));
        assertThat(messages()).isEmpty();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
            billsPayment       | 500 | {}
            billsPayment       | 409 | {"errorCategory":"BusinessRule","errorCode":"InsufficientFunds"}
            billsPayment       | 201 | {"transactionStatus":"failed"}
            createAccountLink  | 500 | {}
            createAccountLink  | 201 | {"status":"active"}
            createDebitMandate | 500 | {}
            createDebitMandate | 201 | {"mandateStatus":"active"}
            createDebitMandate | 202 | {}
            """)
    void anUnclearAnswerStopsForAPerson(String jobType, int status, String body) {
        answer(PROVIDER, status, body);

        isTriedAgain(run(jobType));
        Outcome last = run(jobType, job());

        assertThat(last.retriesLeft()).isZero();
        assertThat(last.message()).contains(transactionId);
        assertThat(messages()).isEmpty();
    }

    /** The question about the first request fails, so nobody knows whether that one was paid. */
    @ParameterizedTest
    @ValueSource(strings = { "billsPayment", "createAccountLink", "createDebitMandate" })
    void aRefusalWithoutTheFirstAnswerIsUnclear(String jobType) {
        answer(PROVIDER, 400, REFUSAL);

        isTriedAgain(run(jobType));
    }

    @Test
    void aPaidBillWhoseMessageIsRefusedIsAnnouncedOnTheNextTry() {
        answer(PROVIDER, 201, PAYMENT);
        ZEEBE.failMessages(Status.Code.UNAVAILABLE);

        isTriedAgain(run("billsPayment"));
        run("billsPayment");

        isAnnouncedAsPaid();
    }

    @ParameterizedTest
    @ValueSource(ints = { 201, 400 })
    void aMessageThatTheWorkflowAlreadyHasIsFine(int status) {
        answer(PROVIDER, status, status == 201 ? PAYMENT : REFUSAL);
        answer(PROVIDER, "/mm/responses/.*", 404, "{}");
        ZEEBE.failMessages(Status.Code.ALREADY_EXISTS);

        assertThat(run("billsPayment").completed()).isNotNull();
    }

    // The check of a bill

    @ParameterizedTest
    @ValueSource(strings = { "[]", "[{}]", "[{\"billReference\":\"other\"}]" })
    void anUnknownBillIsNotPaid(String bills) {
        answer(PROVIDER, 200, bills);

        assertThat(run("validateBill").completed())
                .isEqualTo(Map.of("billStatusError", true, "errorInformation", "Bill Reference not present in account."));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
            200 | {}
            200 | {"billReference":"24450523"}
            200 | <html></html>
            202 | []
            503 | {}
            """)
    void anUnclearListIsAFailedCheckOnlyOnTheLastTry(int status, String body) {
        answer(PROVIDER, status, body);

        isTriedAgain(run("validateBill"));
        assertThat(run("validateBill", job()).completed()).containsEntry("billStatusError", true).containsKey("errorInformation");
    }

    // Links

    @Test
    void aLinkIsAnnouncedWithItsReference() {
        answer(PROVIDER, 202, state(PENDING));
        assertThat(run("createAccountLink").completed()).isEqualTo(Map.of("linkCreationRetryCount", 0));
        assertThat(messages()).isEmpty();
        store("links/link-1", LINK);

        RequestStateDTO callback = new RequestStateDTO();
        callback.setStatus("completed");
        links.created(transactionId, callback);

        isAnnounced("linkResponse", Map.of("linkCreationFailed", false, "linkReference", "link-1"));
    }

    @Test
    void aRepeatedLinkIsTheSameLink() {
        answer(PROVIDER, 400, DUPLICATE);
        store("links/link-1", LINK);

        assertThat(run("createAccountLink").completed()).isEqualTo(Map.of("linkCreationRetryCount", 0));
        isAnnounced("linkResponse", Map.of("linkCreationFailed", false, "linkReference", "link-1"));
    }

    @Test
    void aRefusedLinkIsAnnounced() {
        answer(PROVIDER, 400, REFUSAL);
        answer(PROVIDER, "/mm/responses/.*", 404, "{}");

        assertThat(ZEEBE.run("createAccountLink", job("linkCreationRetryCount", 1)).completed()).containsEntry("linkCreationRetryCount", 2);
        isAnnounced("linkResponse", Map.of("linkCreationFailed", true, "errorInformation", "Not enough money"));
    }

    @Test
    void aLinkThatCannotBeCountedIsNotMade() {
        answer(PROVIDER, 201, LINK);

        assertThat(ZEEBE.run("createAccountLink", job("linkCreationRetryCount", "x")).completed()).isNull();
        assertThat(received()).isEmpty();
        assertThat(messages()).isEmpty();
    }

    // Mandates

    @Test
    void aMandateIsForTenPaymentsIfTheNumberIsNull() {
        answer(PROVIDER, 201, MANDATE);

        run("createDebitMandate", with(job(), "numberOfPayments", null));

        assertThat(received()).singleElement().asString().contains("\"numberOfPayments\":10");
    }

    @Test
    void aMandateNeedsItsReference() {
        answer(PROVIDER, 202, state(PENDING));
        answer(PROVIDER, "/mm/responses/.*", 404, "{}");
        isTriedAgain(run("createDebitMandate"));

        store("requeststates/s-1", state(PENDING));
        isTriedAgain(run("createDebitMandate"));

        store("debitmandates/mandate-1", MANDATE);
        assertThat(run("createDebitMandate").completed()).isEqualTo(Map.of("mandateCreateFailed", false, "mandateReference", "mandate-1"));
    }

    @ParameterizedTest
    @ValueSource(ints = { 202, 400 })
    void aRefusedMandateHasNoMessage(int status) {
        answer(PROVIDER, status, status == 202 ? "{}" : REFUSAL);
        store("errors/error-1", REFUSAL);

        assertThat(run("createDebitMandate").completed())
                .isEqualTo(Map.of("mandateCreateFailed", true, "errorCode", "InsufficientFunds", "errorInformation", "Not enough money"));
        assertThat(messages()).isEmpty();
    }

    // All of them

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
            billsPayment       | "amount":"100.10",         | ``             | amount
            billsPayment       | ,"currency":"USD"          | ``             | currency
            billsPayment       | "partyIdType":"MSISDN",    | ``             | identifier
            billsPayment       | "partyIdentifier":"24450523" | "fspId":"x"  | payee
            createAccountLink  | "partyIdType":"ACCOUNT_ID", | ``            | partyIdType
            createDebitMandate | "payer"                    | "other"        | payer
            createAccountLink  | {"payer"                   | "payer"        | readable
            billsPayment       | MSISDN                     | Jane           | readable
            """)
    void aRequestThatLacksSomethingIsNotSent(String jobType, String part, String instead, String reason) {
        Outcome outcome = ZEEBE.run(jobType, job("channelRequest", CHANNEL_REQUEST.replaceFirst(Pattern.quote(part), instead)));

        assertThat(outcome.retriesLeft()).isZero();
        assertThat(outcome.message()).contains(reason).doesNotContain("Jane", "27710101999");
        assertThat(received()).isEmpty();
        assertThat(messages()).isEmpty();
    }

    @ParameterizedTest
    @CsvSource({ "createDebitMandate, transactionId", "createAccountLink, isRtpRequest", "billsPayment, channelRequest" })
    void withoutItsVariableAStepSendsNothing(String jobType, String variable) {
        Outcome outcome = ZEEBE.run(jobType, job(variable, null));

        assertThat(outcome.retriesLeft()).isZero();
        assertThat(outcome.message()).isEqualTo("Zeebe variable '" + variable + "' is missing");
        assertThat(received()).isEmpty();
    }

    @Test
    void theRequestAndTheAnswerStayOutOfTheLogAndTheIncident(CapturedOutput log) {
        String refusal = REFUSAL.replace("Not enough money", "Not valid for Jane");
        for (String jobType : new String[] { "billsPayment", "validateBill", "createAccountLink", "createDebitMandate" }) {
            for (int status : new int[] { 200, 400, 500 }) {
                answer(PROVIDER, status, refusal);
                assertThat(String.valueOf(run(jobType).message())).doesNotContain("27710101999", "24450523", "Jane");
            }
            answer(PROVIDER, "/mm/responses/.*", 404, "{}");
            run(jobType);
        }

        assertThat(log.getAll()).contains(transactionId).doesNotContain("27710101999", "24450523", "Jane", "token-1");
    }
}
