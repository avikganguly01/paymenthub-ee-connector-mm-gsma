package org.mifos.connector.gsma.recording;

import static org.assertj.core.api.Assertions.assertThat;

import com.github.tomakehurst.wiremock.verification.LoggedRequest;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mifos.connector.common.gsma.dto.ErrorDTO;
import org.mifos.connector.common.gsma.dto.GSMATransaction;
import org.mifos.connector.common.gsma.dto.RequestStateDTO;
import org.mifos.connector.common.worker.WorkerHarness.Outcome;
import org.mifos.connector.common.worker.WorkerHarness.Started;
import org.springframework.boot.json.JsonParserFactory;
import org.springframework.test.annotation.DirtiesContext;

class WorkersTest extends GsmaRecording {

    @Test
    void theConnectorOpensFifteenWorkers() {
        assertThat(ZEEBE.jobTypes()).containsExactlyInAnyOrder("initiateTransfer", "initiateIntTransfer", "initiatePayeeDeposit",
                "transactionState", "checkAccountStatus", "billsPayment", "validateBill", "createAccountLink", "createDebitMandate",
                "quote-gsma-payer", "transactionResponse", "payeeProcess", "sendTimeoutChannel", "sendFailureChannel",
                "sendConfirmationChannel");
    }

    @ParameterizedTest
    @CsvSource({ "initiateTransfer, transactionId", "initiatePayeeDeposit, transactionId", "initiatePayeeDeposit, gsmaChannelRequest",
            "initiateIntTransfer, gsmaChannelRequest", "transactionState, gsmaChannelRequest", "payeeProcess, channelRequest" })
    void aMissingVariableStopsTheJobBeforeAnythingIsSent(String jobType, String variable) {
        Outcome outcome = run(jobType, job(variable, null));

        assertThat(outcome.retriesLeft()).isZero();
        assertThat(outcome.message()).contains("Zeebe variable '" + variable + "' is missing");
        assertThat(received()).isEmpty();
        assertThat(messages()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = { "checkAccountStatus", "createAccountLink" })
    void today_withoutIsRtpRequestTheJobStops(String jobType) {
        stopsAndTellsNobody(jobType, job("isRtpRequest", null));
        assertThat(received()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = { "initiateTransfer", "billsPayment", "createAccountLink", "createDebitMandate" })
    void aRequestWithoutAnAnswerIsSentOnce(String jobType) {
        noAnswer(PROVIDER, ".*");
        noAnswer(CHANNEL, ".*");

        run(jobType, job());

        assertThat(received()).hasSize(1);
    }

    // Transfers, sent to channel

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = "bluebank")
    void aTransferIsSentToThePayeesBank(String tenant) {
        answer(CHANNEL, 200, state("\"status\":\"pending\""));
        Map<String, Object> job = job("payeeTenantId", tenant);

        assertThat(after("initiateTransfer", job))
                .isEqualTo(with(job, "payeeTenantId", tenant, "paymentTransferRetry", -1, "transactionFailed", false));
        assertThat(messages()).containsExactly("transferResponse " + transactionId);
        assertThat(received()).containsExactly("POST /channel/gsma/deposit\ncontent-type: application/json"
                + (tenant == null ? "" : "\nplatform-tenantid: " + tenant) + sorted(GSMA_REQUEST));
    }

    @Test
    void today_anUnreachableChannelCountsAsSent() {
        noAnswer(CHANNEL, ".*");
        Map<String, Object> job = job("payeeTenantId", "bluebank");

        assertThat(after("initiateTransfer", job)).isEqualTo(with(job, "paymentTransferRetry", -1, "transactionFailed", false));
        assertThat(messages()).containsExactly("transferResponse " + transactionId);
    }

    @Test
    void today_aTransferThatGetsNoIdCountsAsSent() {
        answer(CHANNEL, 200, "{\"status\":\"pending\"}");

        assertThat(after("initiateTransfer", job())).containsEntry("transactionFailed", false);
        assertThat(messages()).containsExactly("transferResponse " + transactionId);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            400 | {"responseCode":"01","responseDescription":"The request isn't valid"}
            500 | {"status":500}
            """, quoteCharacter = '`')
    void today_aRefusedTransferIsReportedAsFailedAndThenAsSent(int status, String body) {
        answer(CHANNEL, status, body);

        after("initiateTransfer", job());

        assertThat(messages()).containsExactly("transferResponse " + transactionId, "transferResponse " + transactionId);
        assertThat(ZEEBE.messages().getFirst().variables()).isEqualTo(Map.of("transactionFailed", true, "errorInformation", body));
        assertThat(ZEEBE.messages().getLast().variables()).containsEntry("transactionFailed", false);
    }

    @Test
    void anInternationalTransferSetsTheRetryCounter() {
        answer(CHANNEL, 200, state("\"status\":\"pending\""));
        Map<String, Object> job = job("payeeTenantId", "bluebank", "quoteId", "q-1", "quoteReference", "quote-1");

        assertThat(completed("initiateIntTransfer", job)).isEqualTo(with(job, "paymentTransferRetry", -1));
    }

    @Test
    void aPayeeDepositSetsTheConvertedAmounts() {
        answer(CHANNEL, 200, state("\"status\":\"pending\""));

        assertThat(completed("initiatePayeeDeposit", job()))
                .isEqualTo(job("paymentTransferRetry", -1, "receivingAmount", "1800.50", "receivingCurrency", "ZAR", "senderAmount",
                        "55.20", "senderCurrency", "EUR", "currencyPair", "EUR/ZAR", "currencyPairRate", "32.62"));
    }

    @ParameterizedTest
    @ValueSource(strings = { "initiateIntTransfer", "initiatePayeeDeposit" })
    void today_theOtherTwoTransfersAreNeverSentAndNobodyIsTold(String jobType) {
        run(jobType, job("payeeTenantId", "bluebank"));

        assertThat(received()).isEmpty();
        assertThat(messages()).isEmpty();
    }

    // transactionState

    /** Sends the transfer first, as a workflow does before a check. */
    private Map<String, Object> sentTransfer() {
        answer(CHANNEL, 200, state("\"status\":\"pending\""));
        run("initiateTransfer", job());
        ZEEBE.clear();
        CHANNEL.resetAll();
        return job("paymentTransferRetry", 1);
    }

    @Test
    void aCompletedTransferIsPaid() {
        Map<String, Object> job = sentTransfer();
        answer(CHANNEL, 200, state("\"status\":\"completed\""));

        assertThat(after("transactionState", job)).isEqualTo(with(job, "paymentTransferRetry", 2, "statusAvailable", true,
                "transactionStatus", "completed", "transactionFailed", false, "transferState", "COMMITTED"));
        assertThat(messages()).containsExactly("transfer-message " + transactionId, "transferResponse " + transactionId);
        assertThat(ZEEBE.messages()).allSatisfy(
                message -> assertThat(message.variables()).isEqualTo(Map.of("transactionFailed", false, "transferState", "COMMITTED")));
        assertThat(received()).containsExactly("GET /channel/requeststates/" + serverId + "\nplatform-tenantid: bluebank");
    }

    @Test
    void theFirstCheckIsNumberOne() {
        Map<String, Object> job = sentTransfer();
        job.remove("paymentTransferRetry");
        answer(CHANNEL, 200, state("\"status\":\"completed\""));

        assertThat(after("transactionState", job)).containsEntry("paymentTransferRetry", 1);
    }

    @Test
    void aFailedTransferFails() {
        Map<String, Object> job = sentTransfer();
        answer(CHANNEL, 200, state("\"status\":\"failed\",\"error\":" + REFUSAL));

        Map<String, Object> variables = after("transactionState", job);

        assertThat(variables.get("errorInformation")).isNotNull();
        assertThat(withoutErrorText(variables)).isEqualTo(
                with(job, "paymentTransferRetry", 2, "statusAvailable", true, "transactionStatus", "failed", "transactionFailed", true));
        assertThat(messages()).containsExactly("transferResponse " + transactionId);
    }

    @Test
    void today_aPendingTransferCountsAsPaid() {
        Map<String, Object> job = sentTransfer();
        answer(CHANNEL, 200, state("\"status\":\"pending\""));

        assertThat(after("transactionState", job)).isEqualTo(with(job, "paymentTransferRetry", 2, "statusAvailable", true,
                "transactionStatus", "pending", "transactionFailed", false, "transferState", "COMMITTED"));
        assertThat(messages()).containsExactly("transfer-message " + transactionId, "transferResponse " + transactionId);
    }

    @ParameterizedTest
    @ValueSource(ints = { 404, 500 })
    void today_aMissingStatusFailsTheTransfer(int status) {
        Map<String, Object> job = sentTransfer();
        answer(CHANNEL, status, SERVER_ERROR);

        assertThat(after("transactionState", job)).isEqualTo(with(job, "paymentTransferRetry", 2, "statusAvailable", false,
                "transactionFailed", true, "errorInformation", printed("{}", ErrorDTO.class)));
        assertThat(messages()).containsExactly("transferResponse " + transactionId);
    }

    @Test
    void today_theCheckStopsWithoutAnAnswerFromChannel() {
        Map<String, Object> job = sentTransfer();
        noAnswer(CHANNEL, ".*");

        stopsAndTellsNobody("transactionState", job);
    }

    @Test
    void today_theCheckStopsIfNoTransferWasSent() {
        stopsAndTellsNobody("transactionState", job("serverCorrelationId", null));
        assertThat(received()).isEmpty();
    }

    @Test
    void today_aFailureWithoutAReasonIsNotAnnounced() {
        Map<String, Object> job = sentTransfer();
        answer(CHANNEL, 200, state("\"status\":\"failed\""));

        assertThat(after("transactionState", job))
                .isEqualTo(with(job, "paymentTransferRetry", 2, "statusAvailable", true, "transactionStatus", "failed"));
        assertThat(messages()).isEmpty();
    }

    // Steps that ask the provider

    enum Step {

        BILL("billsPayment", null, "transactionFailed", "transferResponse"), //
        LINK("createAccountLink", "linkCreationRetryCount", "linkCreationFailed", "linkResponse"), //
        MANDATE("createDebitMandate", null, "mandateCreateFailed", null), //
        BILLS("validateBill", null, "billStatusError", null), //
        QUOTE("quote-gsma-payer", "quoteRetryCount", "gsmaQuoteFailed", "gsmaQuoteResponse");

        final String jobType;
        final String counter;
        final String failureFlag;
        /** Null if the workflow doesn't wait for one. */
        final String message;

        Step(String jobType, String counter, String failureFlag, String message) {
            this.jobType = jobType;
            this.counter = counter;
            this.failureFlag = failureFlag;
            this.message = message;
        }
    }

    /** The job's variables, and the counter that its first run sets. */
    private Map<String, Object> counted(Step step) {
        return step.counter == null ? job() : job(step.counter, 0);
    }

    private List<String> announcement(Step step) {
        return step.message == null ? List.of() : List.of(step.message + " " + transactionId);
    }

    /**
     * {@link #today_theErrorTextDiffersFromStepToStep} has the texts. Core's StepHandler will set both variables in any
     * step.
     */
    private static Map<String, Object> withoutErrorText(Map<String, Object> variables) {
        variables.keySet().removeAll(List.of("errorCode", "errorInformation"));
        return variables;
    }

    /** @return the reason that the workflow is given */
    private Object isReportedAsFailed(Step step, int status, String body) {
        answer(PROVIDER, status, body);

        Map<String, Object> variables = after(step.jobType, job());
        Object reason = variables.get("errorInformation");
        assertThat(withoutErrorText(variables)).isEqualTo(with(counted(step), step.failureFlag, true));
        assertThat(messages()).isEqualTo(announcement(step));
        return reason;
    }

    private static void stopsAndTellsNobody(String jobType, Map<String, Object> job) {
        Outcome outcome = run(jobType, job);

        assertThat(outcome.completed()).isNull();
        assertThat(outcome.retriesLeft()).isZero();
        assertThat(messages()).isEmpty();
    }

    @ParameterizedTest
    @EnumSource
    void aRefusalIsReported(Step step) {
        assertThat(isReportedAsFailed(step, 400, REFUSAL)).isNotNull();
    }

    @ParameterizedTest
    @CsvSource({ "BILLS, 404", "BILLS, 500", "QUOTE, 404", "QUOTE, 500" })
    void aBillCheckOrAQuoteReportsAnErrorInJsonOnItsLastTry(Step step, int status) {
        isReportedAsFailed(step, status, SERVER_ERROR);
    }

    @ParameterizedTest
    @EnumSource(names = { "BILL", "LINK", "MANDATE" })
    void today_aServerErrorCountsAsARefusal(Step step) {
        isReportedAsFailed(step, 500, SERVER_ERROR);
    }

    @ParameterizedTest
    @ValueSource(ints = { 201, 202 })
    void today_anAcceptedBillPaymentCountsAsFailed(int status) {
        isReportedAsFailed(Step.BILL, status, state("\"status\":\"pending\""));
    }

    @ParameterizedTest
    @CsvSource({ "LINK, 200", "LINK, 201", "MANDATE, 200", "MANDATE, 202" })
    void today_onlyOneStatusCountsAsDone(Step step, int status) {
        isReportedAsFailed(step, status, state("\"linkReference\":\"link-1\",\"mandateReference\":\"mandate-1\""));
    }

    @ParameterizedTest
    @EnumSource(names = { "BILL", "LINK" })
    void today_withoutAnAnswerTheWorkflowIsNotTold(Step step) {
        noAnswer(PROVIDER, ".*");
        assertThat(after(step.jobType, job())).isEqualTo(counted(step));

        answer(TOKENS, 401, "{\"errorCode\":\"401\",\"errorMessage\":\"Unknown client\"}");
        assertThat(after(step.jobType, job())).isEqualTo(counted(step));

        assertThat(messages()).isEmpty();
    }

    @Test
    void today_anErrorThatIsNotJsonIsNotReported() {
        answer(PROVIDER, 503, "<html>Unavailable</html>");

        assertThat(after("createAccountLink", job())).isEqualTo(counted(Step.LINK));
        stopsAndTellsNobody("validateBill", job());
    }

    @Test
    void aMandateWithoutAClearAnswerStopsTheJob() {
        noAnswer(PROVIDER, ".*");
        stopsAndTellsNobody("createDebitMandate", job());

        answer(PROVIDER, 503, "<html>Unavailable</html>");
        stopsAndTellsNobody("createDebitMandate", job());

        answer(TOKENS, 401, "{\"errorCode\":\"401\",\"errorMessage\":\"Unknown client\"}");
        stopsAndTellsNobody("createDebitMandate", job());
    }

    @Test
    void today_withoutAnAnswerTheJobStops() {
        noAnswer(PROVIDER, ".*");
        stopsAndTellsNobody("validateBill", job());

        answer(TOKENS, 401, "{\"errorCode\":\"401\",\"errorMessage\":\"Unknown client\"}");
        stopsAndTellsNobody("validateBill", job());
    }

    @ParameterizedTest
    @CsvSource({ "quote-gsma-payer, gsmaQuoteFailed, true", "transactionResponse, transactionObjectAvailable, false" })
    void withoutAClearAnswerOnlyTheLastTryFails(String jobType, String variable, boolean value) {
        noAnswer(PROVIDER, ".*");
        assertThat(ZEEBE.run(jobType, job()).retriesLeft()).isEqualTo(2);
        assertThat(messages()).isEmpty();
        assertThat(after(jobType, job())).containsEntry(variable, value);

        answer(PROVIDER, 503, "<html>Unavailable</html>");
        assertThat(after(jobType, job())).containsEntry(variable, value);

        answer(PROVIDER, 202, state("\"status\":\"pending\""));
        assertThat(after(jobType, job())).containsEntry(variable, value);

        answer(TOKENS, 401, "{\"errorCode\":\"401\",\"errorMessage\":\"Unknown client\"}");
        assertThat(after(jobType, job())).containsEntry(variable, value);
    }

    @Test
    void aQuoteForAnUnreadableTransferIsNotTriedAgain() {
        assertThat(ZEEBE.run("quote-gsma-payer", job("gsmaChannelRequest", "{")).retriesLeft()).isZero();
        assertThat(received()).isEmpty();
        assertThat(messages()).isEmpty();
    }

    @Test
    void today_theErrorTextDiffersFromStepToStep() {
        answer(PROVIDER, 400, REFUSAL);
        answer(PROVIDER, "/mm/responses/.*", 404, "{}");
        String printed = printed(REFUSAL, ErrorDTO.class);
        Map<Step, String> texts = Map.of(Step.BILL, REFUSAL, Step.LINK, "Not enough money", Step.MANDATE, "InsufficientFunds", Step.BILLS,
                printed, Step.QUOTE, "Not enough money");
        texts.forEach((step, text) -> assertThat(after(step.jobType, job())).as(step.jobType).containsEntry("errorInformation", text));

        Map<String, Object> job = sentTransfer();
        String failed = state("\"status\":\"failed\",\"error\":" + REFUSAL);
        answer(CHANNEL, 200, failed);
        assertThat(after("transactionState", job)).containsEntry("errorInformation", printed(failed, RequestStateDTO.class));
    }

    @Test
    void aBillPaymentIsSent() {
        answer(PROVIDER, 200, state("\"status\":\"pending\""));

        assertThat(after("billsPayment", job())).isEqualTo(job());
        assertThat(messages()).isEmpty();
        assertThat(received()).containsExactly(
                toProvider("/accounts/MSISDN/+27710101999/bills/24450523/payments", "{\"amountPaid\":\"100.10\",\"currency\":\"USD\"}"));
    }

    @ParameterizedTest
    @CsvSource({ "false, , 0, msisdn/+27710101999, account_id, 24450523", "true, 1, 2, account_id/24450523, msisdn, +27710101999" })
    void aLinkIsRequested(boolean payeeInitiated, Integer count, int newCount, String destination, String sourceType, String source) {
        answer(PROVIDER, 202, state("\"status\":\"pending\""));
        Map<String, Object> job = job("isRtpRequest", payeeInitiated, "linkCreationRetryCount", count);

        assertThat(after("createAccountLink", job)).isEqualTo(with(job, "linkCreationRetryCount", newCount));
        assertThat(messages()).isEmpty();
        assertThat(received()).containsExactly(toProvider("/accounts/" + destination + "/links", """
                {"sourceAccountIdentifiers":[{"key":"%s","value":"%s"}],"status":"active","mode":"both"}""".formatted(sourceType, source)));
    }

    @ParameterizedTest
    @CsvSource({ ", 10", "3, 3" })
    void aMandateIsCreated(Integer payments, int sent) {
        answer(PROVIDER, 201, "{\"mandateReference\":\"mandate-1\"}");
        Map<String, Object> job = job("numberOfPayments", payments);

        assertThat(after("createDebitMandate", job)).isEqualTo(with(job, "mandateCreateFailed", false, "mandateReference", "mandate-1"));
        assertThat(received()).containsExactly(toProvider("/accounts/msisdn/+27710101999/debitmandates", """
                {"amountLimit":"100.10","currency":"USD","numberOfPayments":%d,"requestDate":"<time>","startDate":"<time>"}"""
                .formatted(sent)));
    }

    @Test
    void aBillThatTheProviderListsIsValid() {
        answer(PROVIDER, 200, "[{\"billReference\":\"other\"},{\"billReference\":\"24450523\"}]");

        assertThat(after("validateBill", job())).isEqualTo(job("billStatusError", false));
        assertThat(received()).containsExactly(toProvider("/accounts/MSISDN/+27710101999/bills"));
    }

    @ParameterizedTest
    @ValueSource(strings = { "[]", "[{\"billReference\":\"other\"}]" })
    void aBillThatTheProviderDoesNotListIsNotValid(String bills) {
        answer(PROVIDER, 200, bills);

        assertThat(after("validateBill", job()))
                .isEqualTo(job("billStatusError", true, "errorInformation", "Bill Reference not present in account."));
    }

    @Test
    void theFirstQuoteIsTaken() {
        answer(PROVIDER, 201, "{\"quotationReference\":\"quote-1\",\"quotes\":[{\"quoteId\":\"q-1\"},{\"quoteId\":\"q-2\"}]}");

        assertThat(after("quote-gsma-payer", job("quoteRetryCount", 1)))
                .isEqualTo(job("quoteRetryCount", 2, "gsmaQuoteFailed", false, "quoteId", "q-1", "quoteReference", "quote-1"));
        assertThat(messages()).containsExactly("gsmaQuoteResponse " + transactionId);
        assertThat(received()).containsExactly(toProvider("/quotations",
                """
                        {"requestDate":"<time>","debitParty":[{"key":"msisdn","value":"+27710202999"}],
                         "creditParty":[{"key":"accountid","value":"30330303"}],"senderKyc":{"nationality":"ZA","gender":"f"},"requestAmount":"55.20",
                         "requestCurrency":"EUR","type":"inttransfer"}"""));
    }

    @Test
    void theTransactionBehindTheLinkIsReturned() {
        String transaction = "{\"transactionReference\":\"ref-1\",\"amount\":\"100.10\",\"currency\":\"USD\"}";
        answer(PROVIDER, "/mm/responses/.*", 200, "{\"link\":\"transactions/ref-1\"}");
        answer(PROVIDER, "/mm/transactions/.*", 200, transaction);

        assertThat(after("transactionResponse", job()))
                .isEqualTo(job("transactionObjectAvailable", true, "transactionObject", printed(transaction, GSMATransaction.class)));
        assertThat(received()).containsExactly(toProvider("/responses/" + transactionId), toProvider("/transactions/ref-1"));
    }

    @ParameterizedTest
    @CsvSource({ "404, 200", "500, 200", "200, 404", "200, 500" })
    void aTransactionThatCannotBeReadIsNotAvailable(int linkStatus, int transactionStatus) {
        answer(PROVIDER, "/mm/responses/.*", linkStatus, "{\"link\":\"transactions/ref-1\"}");
        answer(PROVIDER, "/mm/transactions/.*", transactionStatus, "{\"transactionReference\":\"ref-1\"}");

        assertThat(withoutErrorText(after("transactionResponse", job()))).isEqualTo(job("transactionObjectAvailable", false));
    }

    // Steps that ask nobody

    @ParameterizedTest
    @CsvSource({ "false, , 0", "true, 1, 2" })
    void anyAccountIsFoundWithoutAsking(boolean payeeInitiated, Integer count, int newCount) {
        Map<String, Object> job = job("isRtpRequest", payeeInitiated, "payeeAccountStatusRetry", count);

        assertThat(after("checkAccountStatus", job)).isEqualTo(with(job, "payeeAccountStatusRetry", newCount, "partyLookupFailed", false));
        assertThat(messages()).containsExactly("accountStatus " + transactionId);
        assertThat(received()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = { "sendTimeoutChannel", "sendFailureChannel", "sendConfirmationChannel" })
    void aStepThatOnlyLogsChangesNothing(String jobType) {
        assertThat(after(jobType, job())).isEqualTo(job());
        assertThat(messages()).isEmpty();
        assertThat(ZEEBE.started()).isEmpty();
        assertThat(received()).isEmpty();
    }

    @Test
    void thePayeesWorkflowIsStarted() {
        assertThat(after("payeeProcess", job())).isEqualTo(job());

        String quote = """
                {"amountType":"SEND","amount":{"amount":"100.10","currency":"USD"},
                 "payer":{"partyIdInfo":{"partyIdType":"MSISDN","partyIdentifier":"+27710101999","partySubIdOrType":null,"fspId":null},
                          "merchantClassificationCode":null,"name":null,"personalInfo":null},
                 "payee":{"partyIdInfo":{"partyIdType":"ACCOUNT_ID","partyIdentifier":"24450523","partySubIdOrType":null,"fspId":null},
                          "merchantClassificationCode":null,"name":null,"personalInfo":null},
                 "transactionId":null,"transactionRequestId":null,"quoteId":null,"fees":null,"transactionType":null,
                 "geoCode":null,"note":null,"expiration":null,"extensionList":null}""";
        assertThat(ZEEBE.started()).containsExactly(
                new Started("gsma_payee_process", job("quoteSwitchRequest", JsonParserFactory.getJsonParser().parseMap(quote))));
    }

    // The token

    // starts anew afterwards, or the last token would stay for the other tests
    @Test
    @DirtiesContext(methodMode = DirtiesContext.MethodMode.AFTER_METHOD)
    void aTokenIsUsedUntilItExpires() {
        assertThat(tokenSent("token-2", 0)).isEqualTo("Bearer token-2");
        assertThat(tokenSent("token-3", 3600)).isEqualTo("Bearer token-3");
        assertThat(tokenSent("token-4", 3600)).isEqualTo("Bearer token-3");

        assertThat(requests(TOKENS)).hasSize(2)
                .allSatisfy(request -> assertThat(describe(request))
                        .isEqualTo("POST /token\nauthorization: Basic a2V5OnNlY3JldA==\ncontent-type: application/x-www-form-urlencoded"
                                + "\ngrant_type=client_credentials"));
    }

    private String tokenSent(String offered, int expiresIn) {
        answerToken(offered, expiresIn);
        run("validateBill", job());
        return requests(PROVIDER).getLast().getHeader("Authorization");
    }

    // IDs and callback addresses

    @ParameterizedTest
    @CsvSource({ "billsPayment, the transaction's, https://gsma.example/bills/payment/callback/the transaction's",
            "createAccountLink, the transaction's, https://gsma.example/links/callback/the transaction's", "createDebitMandate, , ",
            "initiateTransfer, the transaction's, " })
    void today_notEveryStepSendsAnIdAndACallbackAddress(String jobType, String id, String callback) {
        run(jobType, job());

        LoggedRequest sent = requests(jobType.equals("initiateTransfer") ? CHANNEL : PROVIDER).getFirst();
        String correlationId = sent.getHeader("X-CorrelationID");
        assertThat(correlationId == null ? null : correlationId.replace(transactionId, "the transaction's")).isEqualTo(id);
        String address = sent.getHeader("X-Callback-URL");
        assertThat(address == null ? null : address.replace(transactionId, "the transaction's")).isEqualTo(callback);
    }
}
