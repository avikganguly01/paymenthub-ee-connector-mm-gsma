package org.mifos.connector.gsma.recording;

import static org.assertj.core.api.Assertions.assertThat;

import com.github.tomakehurst.wiremock.verification.LoggedRequest;
import io.grpc.Status;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mifos.connector.common.gsma.dto.RequestStateDTO;
import org.mifos.connector.common.worker.WorkerHarness.Message;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.springframework.util.ClassUtils;
import org.springframework.web.client.RestClient;

class EndpointsTest extends GsmaRecording {

    private static final HttpClient CLIENT = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    private static final String STACK_TRACE = "text/plain\n<stack trace>";
    private static final String ACCOUNT = "/MSISDN/%2B27710101999";
    private static final String MANDATE = "/account/debitmandate" + ACCOUNT;
    private static final String REVERSAL = "/transaction/reverse/client-1";
    private static final String COMPLETED = "\"status\":\"completed\"";
    private static final String FAILED = "\"status\":\"failed\",\"error\":" + REFUSAL;

    @Autowired
    private Environment environment;

    private String get(String path) {
        return describe(send("GET", path, ""));
    }

    private String post(String path, String body) {
        return describe(send("POST", path, body));
    }

    private HttpResponse<String> send(String method, String path, String body, String... headers) {
        // the connector's paths are on Camel's own port, and on Spring's once Camel is gone
        String port = ClassUtils.isPresent("org.apache.camel.CamelContext", null) ? "camel.server-port" : "local.server.port";
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://localhost:" + environment.getRequiredProperty(port) + path))
                .method(method, HttpRequest.BodyPublishers.ofString(body));
        if (!body.isEmpty()) {
            request.header("Content-Type", "application/json");
        }
        for (int i = 0; i < headers.length; i += 2) {
            request.header(headers[i], headers[i + 1]);
        }
        try {
            return CLIENT.send(request.build(), HttpResponse.BodyHandlers.ofString());
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** Status, and if there is a body, its content type and the body on a new line. */
    private static String describe(HttpResponse<String> response) {
        String body = response.body().replaceFirst("(?s)^[\\w.]+Exception\\b.*\n\tat .*", "<stack trace>");
        return response.statusCode()
                + (body.isEmpty() ? "" : " " + response.headers().firstValue("Content-Type").orElse(null) + sorted(body));
    }

    private static String json(int status, String body) {
        return status + " application/json" + sorted(body);
    }

    @Test
    void theRootAnswersWithFixedTexts() {
        assertThat(get("/")).matches("200 .*\nGET Good");
        assertThat(post("/", "{}")).matches("200 .*\nAll Post Good");
        assertThat(received()).isEmpty();
    }

    @Test
    void healthIsOnTheManagementPort() {
        String port = environment.getRequiredProperty("local.management.port");

        assertThat(RestClient.create("http://localhost:" + port).get().uri("/actuator/health/liveness").retrieve().body(String.class))
                .isEqualTo("{\"status\":\"UP\"}");
    }

    @Test
    void today_theRootHasNoContentType() {
        assertThat(get("/")).isEqualTo("200 null\nGET Good");
    }

    @ParameterizedTest
    @ValueSource(strings = { "status", "name", "balance", "statements", "transactions" })
    void today_theseAccountPathsAnswerWithoutAskingTheProvider(String path) {
        assertThat(get("/account/" + path + ACCOUNT)).isEqualTo("204");
        assertThat(received()).isEmpty();
    }

    @Test
    void anAuthorizationCodeIsCreated() {
        answer(PROVIDER, 201, "{\"authorisationCode\":\"code-1\",\"codeState\":\"active\"}");

        assertThat(get("/account/authcode" + ACCOUNT)).isEqualTo("201 application/json\ncode-1");
        assertThat(received())
                .containsExactly(toProvider("/accounts/MSISDN/+27710101999/authorisationcodes", "{\"requestDate\":\"<time>\"}"));
    }

    @ParameterizedTest
    @ValueSource(strings = { "bills", "billcompanies" })
    void aListIsPassedOn(String list) {
        answer(PROVIDER, 200, "[{\"billReference\":\"bill-1\",\"amountDue\":\"100.10\"}]");

        assertThat(get("/account/" + list + ACCOUNT)).isEqualTo(json(200, "[{\"billReference\":\"bill-1\",\"amountDue\":\"100.10\"}]"));
        assertThat(received()).containsExactly(toProvider("/accounts/MSISDN/+27710101999/" + list));
    }

    @ParameterizedTest
    @ValueSource(ints = { 400, 500 })
    void anErrorKeepsItsStatus(int status) {
        answer(PROVIDER, status, REFUSAL);

        assertThat(get("/account/authcode" + ACCOUNT)).isEqualTo(json(status, REFUSAL));
        assertThat(post("/bills/payment", CHANNEL_REQUEST)).isEqualTo(json(status, REFUSAL));
        assertThat(get("/account/bills" + ACCOUNT)).isEqualTo("" + status);
        assertThat(get("/account/billcompanies" + ACCOUNT)).isEqualTo("" + status);
        assertThat(post(MANDATE, CHANNEL_REQUEST)).isEqualTo("" + status);
    }

    @Test
    void aBillPaymentIsSent() {
        answer(PROVIDER, 200, state("\"status\":\"pending\""));

        assertThat(post("/bills/payment", CHANNEL_REQUEST)).startsWith("200");
        assertThat(received()).containsExactly(
                toProvider("/accounts/MSISDN/+27710101999/bills/24450523/payments", "{\"amountPaid\":\"100.10\",\"currency\":\"USD\"}"));
        assertThat(messages()).isEmpty();
    }

    @Test
    void today_aBillPaymentAnsweredWith200HasAnEmptyBody() {
        answer(PROVIDER, 200, state("\"status\":\"pending\""));

        assertThat(post("/bills/payment", CHANNEL_REQUEST)).isEqualTo("200");
    }

    @ParameterizedTest
    @ValueSource(ints = { 201, 202 })
    void anotherAnswerToABillPaymentIsPassedOn(int status) {
        String body = state("\"status\":\"pending\"");
        answer(PROVIDER, status, body);

        assertThat(post("/bills/payment", CHANNEL_REQUEST)).isEqualTo(json(status, body));
    }

    @ParameterizedTest
    @ValueSource(ints = { 202, 400 })
    void today_aBillPaymentThatNoWorkflowStartedIsAnnouncedAsFailed(int status) {
        answer(PROVIDER, status, REFUSAL);

        post("/bills/payment", CHANNEL_REQUEST);

        assertThat(messages()).containsExactly("transferResponse " + requests(PROVIDER).getFirst().getHeader("X-CorrelationID"));
    }

    @Test
    void aLinkIsRequested() {
        answer(PROVIDER, 202, state("\"status\":\"pending\""));

        assertThat(post("/links", CHANNEL_REQUEST)).isEqualTo("202");
        assertThat(received()).containsExactly(toProvider("/accounts/msisdn/+27710101999/links",
                "{\"sourceAccountIdentifiers\":[{\"key\":\"account_id\",\"value\":\"24450523\"}],\"status\":\"active\",\"mode\":\"both\"}"));
        assertThat(messages()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(ints = { 200, 201, 400, 500 })
    void today_anyOtherAnswerToALinkEndsInAStackTrace(int status) {
        answer(PROVIDER, status, REFUSAL);

        assertThat(post("/links", CHANNEL_REQUEST)).isEqualTo(status + " " + STACK_TRACE);
        assertThat(messages()).isEmpty();
    }

    @Test
    void aMandateIsAnsweredWithItsReference() {
        answer(PROVIDER, 201, "{\"mandateReference\":\"mandate-1\"}");

        assertThat(describe(send("POST", MANDATE, CHANNEL_REQUEST, "X-CorrelationID", "id-1")))
                .isEqualTo("201 application/json\nmandate-1");
        assertThat(received()).containsExactly(toProvider("/accounts/MSISDN/+27710101999/debitmandates", """
                {"amountLimit":"100.10","currency":"USD","numberOfPayments":10,"requestDate":"<time>","startDate":"<time>"}"""));
        assertThat(requests(PROVIDER).getFirst().getHeader("X-CorrelationID")).isEqualTo("id-1");
    }

    @ParameterizedTest
    @ValueSource(ints = { 200, 202 })
    void today_aMandateAnsweredOtherwiseHasNoReference(int status) {
        answer(PROVIDER, status, "{\"mandateReference\":\"mandate-1\"}");

        assertThat(post(MANDATE, CHANNEL_REQUEST)).isEqualTo("" + status);
    }

    private static void offerTransaction() {
        answer(PROVIDER, "/mm/responses/.*", 200, "{\"link\":\"transactions/ref-0\"}");
        answer(PROVIDER, "/mm/transactions/ref-0", 200, "{\"transactionReference\":\"ref-1\"}");
    }

    @ParameterizedTest
    @ValueSource(ints = { 201, 400, 500 })
    void theTransactionBehindTheLinkIsReversed(int status) {
        offerTransaction();
        answer(PROVIDER, "/mm/transactions/ref-1/reversals", status, "{\"status\":\"from the provider\"}");

        assertThat(describe(send("GET", REVERSAL, "", "X-CorrelationID", "id-1")))
                .isEqualTo(json(status, "{\"status\":\"from the provider\"}"));
        assertThat(received()).containsExactly(toProvider("/responses/client-1"), toProvider("/transactions/ref-0"),
                toProvider("/transactions/ref-1/reversals", "{\"type\":\"reversal\"}"));
        assertThat(requests(PROVIDER).getLast().getHeader("X-CorrelationID")).isEqualTo("id-1");
    }

    @Test
    void aReversalWithoutAnAnswerIsSentOnce() {
        offerTransaction();
        noAnswer(PROVIDER, ".*/reversals");

        get(REVERSAL);

        assertThat(received()).containsOnlyOnce(toProvider("/transactions/ref-1/reversals", "{\"type\":\"reversal\"}"));
    }

    @ParameterizedTest
    @CsvSource({ "404, 200, 404", "500, 200, 500", "200, 404, 404", "200, 500, 500" })
    void aTransactionThatCannotBeReadIsNotReversed(int linkStatus, int transactionStatus, int status) {
        answer(PROVIDER, "/mm/responses/.*", linkStatus, linkStatus == 200 ? "{\"link\":\"transactions/ref-0\"}" : REFUSAL);
        answer(PROVIDER, "/mm/transactions/.*", transactionStatus, REFUSAL);

        assertThat(get(REVERSAL)).isEqualTo(json(status, REFUSAL));
        assertThat(requests(PROVIDER)).allSatisfy(request -> assertThat(request.getMethod().value()).isEqualTo("GET"));
    }

    // Callbacks

    /**
     * Has the step send its request, so that the connector knows the provider's ID.
     *
     * @return the ID the step sent
     */
    private String sent(String jobType, int status) {
        answer(PROVIDER, status, state("\"status\":\"pending\""));
        run(jobType, job());
        String id = requests(PROVIDER).getFirst().getHeader("X-CorrelationID");
        PROVIDER.resetAll();
        return id;
    }

    private String callBack(String path, String state) {
        return describe(send("PUT", path, state(state)));
    }

    @Test
    void aPaidBillIsAnnounced() {
        sent("billsPayment", 200);

        assertThat(callBack("/bills/payment/callback", COMPLETED)).isEqualTo("200");
        assertThat(messages()).containsExactly("transfer-message " + transactionId, "transferResponse " + transactionId);
        assertThat(ZEEBE.messages()).extracting(Message::variables)
                .containsOnly(Map.of("transactionFailed", false, "transferState", "COMMITTED"));
    }

    @Test
    void aFailedBillIsAnnounced() {
        sent("billsPayment", 200);

        assertThat(callBack("/bills/payment/callback", FAILED)).isEqualTo("200");
        assertThat(messages()).containsExactly("transferResponse " + transactionId);
        assertThat(ZEEBE.messages().getFirst().variables()).containsEntry("transactionFailed", true).doesNotContainKey("transferState")
                .extractingByKey("errorInformation").isNotNull();
    }

    @Test
    void today_aFailedBillIsAnnouncedWithTheWholeCallback() {
        sent("billsPayment", 200);

        callBack("/bills/payment/callback", FAILED);

        assertThat(ZEEBE.messages().getFirst().variables()).containsEntry("errorInformation",
                printed(state(FAILED), RequestStateDTO.class));
    }

    @Test
    void aCreatedLinkIsAnnouncedWithItsReference() {
        String id = sent("createAccountLink", 202);
        answer(PROVIDER, "/mm/responses/.*", 200, "{\"link\":\"links/other\"}");
        answer(PROVIDER, "/mm/links/other", 200, "{\"linkReference\":\"link-1\"}");

        assertThat(callBack("/links/callback", COMPLETED)).isEqualTo("200");
        assertThat(messages()).containsExactly("linkResponse " + transactionId);
        assertThat(ZEEBE.messages().getFirst().variables()).isEqualTo(Map.of("linkCreationFailed", false, "linkReference", "link-1"));
        assertThat(received()).containsExactly(toProvider("/responses/" + id), toProvider("/links/other"));
    }

    @Test
    void aFailedLinkIsAnnounced() {
        sent("createAccountLink", 202);

        assertThat(callBack("/links/callback", FAILED)).isEqualTo("200");
        assertThat(messages()).containsExactly("linkResponse " + transactionId);
        assertThat(ZEEBE.messages().getFirst().variables())
                .isEqualTo(Map.of("linkCreationFailed", true, "errorInformation", "Not enough money"));
    }

    @ParameterizedTest
    @ValueSource(ints = { 404, 500 })
    void today_aLinkWithoutItsReferenceIsAnnouncedAsFailed(int status) {
        sent("createAccountLink", 202);
        answer(PROVIDER, status, REFUSAL);

        assertThat(callBack("/links/callback", COMPLETED)).isEqualTo(json(status, REFUSAL));
        assertThat(messages()).containsExactly("linkResponse " + transactionId);
        assertThat(ZEEBE.messages().getFirst().variables())
                .isEqualTo(Map.of("linkCreationFailed", true, "errorInformation", "Error in getting link reference."));
    }

    @ParameterizedTest
    @CsvSource({ "billsPayment, 200, /bills/payment/callback", "createAccountLink, 202, /links/callback" })
    void aCallbackThatZeebeDoesNotTakeIsAnsweredWithAnError(String jobType, int status, String path) {
        sent(jobType, status);
        ZEEBE.failMessages(Status.Code.UNAVAILABLE);

        assertThat(send("PUT", path, state(FAILED)).statusCode()).isGreaterThanOrEqualTo(500);
    }

    @Test
    void today_aCallbackWithAnUnknownIdIsNotAnnounced() {
        assertThat(callBack("/bills/payment/callback", COMPLETED)).isEqualTo("500 " + STACK_TRACE);
        assertThat(callBack("/bills/payment/callback", FAILED)).isEqualTo("500 " + STACK_TRACE);
        assertThat(callBack("/links/callback", FAILED)).isEqualTo("500 " + STACK_TRACE);
        assertThat(messages()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(ints = { 200, 404 })
    void today_aCompletedLinkWithAnUnknownIdGetsTheProvidersStatus(int status) {
        answer(PROVIDER, status, "{\"link\":\"links/other\"}");

        assertThat(callBack("/links/callback", COMPLETED)).isEqualTo(status + " " + STACK_TRACE);
        assertThat(messages()).isEmpty();
    }

    @ParameterizedTest
    @CsvSource({ "billsPayment, 200, /bills/payment/callback, pending", "billsPayment, 200, /bills/payment/callback, failed",
            "createAccountLink, 202, /links/callback, pending", "createAccountLink, 202, /links/callback, failed" })
    void today_aCallbackWithoutAReasonIsNotAnnounced(String jobType, int status, String path, String state) {
        sent(jobType, status);

        assertThat(callBack(path, "\"status\":\"" + state + "\"")).isEqualTo("500 " + STACK_TRACE);
        assertThat(messages()).isEmpty();
    }

    @Test
    void today_aTransferCallbackIsAnnounced() {
        sent("billsPayment", 200);

        assertThat(callBack("/transfer/callback", COMPLETED)).isEqualTo("200");
        assertThat(messages()).containsExactly("transfer-message " + transactionId, "transferResponse " + transactionId);
    }

    // Failures

    @ParameterizedTest
    @CsvSource({ "GET, /account/authcode/msisdn/1", "GET, /account/bills/msisdn/1", "GET, /account/billcompanies/msisdn/1",
            "POST, /bills/payment", "POST, /links", "POST, /account/debitmandate/msisdn/1", "GET, /transaction/reverse/client-1" })
    void today_withoutAnAnswerTheStatusIs200AndTheBodyAStackTrace(String method, String path) {
        String body = method.equals("GET") ? "" : CHANNEL_REQUEST;
        noAnswer(PROVIDER, ".*");
        assertThat(describe(send(method, path, body))).isEqualTo("200 " + STACK_TRACE);

        noAnswer(TOKENS, ".*");
        assertThat(describe(send(method, path, body))).isEqualTo("500 " + STACK_TRACE);
        assertThat(messages()).isEmpty();
    }

    @Test
    void today_aReversalWithoutAnAnswerIsAlsoA200() {
        offerTransaction();
        noAnswer(PROVIDER, ".*/reversals");

        assertThat(get(REVERSAL)).isEqualTo("200 " + STACK_TRACE);
    }

    @Test
    void today_aLinkCallbackIsAlsoA200IfTheProviderGivesNoReference() {
        sent("createAccountLink", 202);
        noAnswer(PROVIDER, ".*");

        assertThat(callBack("/links/callback", COMPLETED)).isEqualTo("200 " + STACK_TRACE);
        assertThat(messages()).isEmpty();
    }

    @ParameterizedTest
    @CsvSource({ "POST, /bills/payment", "POST, /links", "POST, /account/debitmandate/msisdn/1", "PUT, /bills/payment/callback",
            "PUT, /links/callback" })
    void today_brokenJsonIsAnsweredWithAStackTrace(String method, String path) {
        assertThat(describe(send(method, path, "{\"payer\":"))).isEqualTo("500 " + STACK_TRACE);
        assertThat(received()).isEmpty();
    }

    // IDs, callback addresses and times to live

    @ParameterizedTest
    @CsvSource({ "/bills/payment, https://gsma.example/bills/payment/callback", "/links, https://gsma.example/links/callback" })
    void today_aBillPaymentAndALinkIgnoreTheCallersId(String path, String callback) {
        send("POST", path, CHANNEL_REQUEST, "X-CorrelationID", "id-1");

        LoggedRequest sent = requests(PROVIDER).getFirst();
        assertThat(sent.getHeader("X-CorrelationID")).matches("[0-9a-f-]{36}");
        assertThat(sent.getHeader("X-Callback-URL")).isEqualTo(callback);
    }

    @Test
    void today_messagesHaveNoIdAndWait30SecondsOrAnHour() {
        answer(PROVIDER, 400, REFUSAL);
        answer(CHANNEL, 200, state(COMPLETED));
        List.of("checkAccountStatus", "billsPayment", "createAccountLink", "quote-gsma-payer", "initiateTransfer", "transactionState")
                .forEach(jobType -> run(jobType, job()));
        sent("billsPayment", 200);
        callBack("/bills/payment/callback", COMPLETED);
        sent("createAccountLink", 202);
        callBack("/links/callback", FAILED);

        assertThat(ZEEBE.messages())
                .extracting(message -> message.name() + " " + message.messageId() + " " + message.timeToLive().toSeconds())
                .containsOnly("accountStatus null 30", "transferResponse null 30", "linkResponse null 30", "gsmaQuoteResponse null 30",
                        "transfer-message null 3600");
    }
}
