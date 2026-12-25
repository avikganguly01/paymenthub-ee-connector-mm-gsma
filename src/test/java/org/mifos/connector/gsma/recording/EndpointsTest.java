package org.mifos.connector.gsma.recording;

import static org.assertj.core.api.Assertions.assertThat;

import com.github.tomakehurst.wiremock.verification.LoggedRequest;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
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

class EndpointsTest extends GsmaRecording {

    private static final HttpClient CLIENT = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    private static final String STACK_TRACE = "text/plain\n<stack trace>";
    private static final String ACCOUNT = "/msisdn/%2B27710101999";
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
        assertThat(send("GET", "/", "").body()).isEqualTo("GET Good");
        assertThat(send("POST", "/", "{}").body()).isEqualTo("All Post Good");
        assertThat(received()).isEmpty();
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
                .containsExactly(toProvider("/accounts/msisdn/+27710101999/authorisationcodes", "{\"requestDate\":\"<time>\"}"));
    }

    @ParameterizedTest
    @ValueSource(strings = { "bills", "billcompanies" })
    void aListIsPassedOn(String list) {
        answer(PROVIDER, 200, "[{\"billReference\":\"bill-1\",\"amountDue\":\"100.10\"}]");

        assertThat(get("/account/" + list + ACCOUNT)).isEqualTo(json(200, "[{\"billReference\":\"bill-1\",\"amountDue\":\"100.10\"}]"));
        assertThat(received()).containsExactly(toProvider("/accounts/msisdn/+27710101999/" + list));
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

        assertThat(post("/bills/payment", CHANNEL_REQUEST)).isEqualTo("200");
        assertThat(received()).containsExactly(
                toProvider("/accounts/MSISDN/+27710101999/bills/24450523/payments", "{\"amountPaid\":\"100.10\",\"currency\":\"USD\"}"));
        assertThat(messages()).isEmpty();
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

        assertThat(post(MANDATE, CHANNEL_REQUEST)).isEqualTo("201 application/json\nmandate-1");
        assertThat(received()).containsExactly(toProvider("/accounts/msisdn/+27710101999/debitmandates", """
                {"amountLimit":"100.10","currency":"USD","numberOfPayments":10,"requestDate":"<time>","startDate":"<time>"}"""));
    }

    @ParameterizedTest
    @ValueSource(ints = { 200, 202 })
    void today_aMandateAnsweredOtherwiseHasNoReference(int status) {
        answer(PROVIDER, status, "{\"mandateReference\":\"mandate-1\"}");

        assertThat(post(MANDATE, CHANNEL_REQUEST)).isEqualTo("" + status);
    }

    @ParameterizedTest
    @ValueSource(ints = { 201, 400, 500 })
    void theTransactionBehindTheLinkIsReversed(int status) {
        answer(PROVIDER, "/mm/responses/.*", 200, "{\"link\":\"transactions/ref-0\"}");
        answer(PROVIDER, "/mm/transactions/ref-0", 200, "{\"transactionReference\":\"ref-1\"}");
        answer(PROVIDER, "/mm/transactions/ref-1/reversals", status, "{\"status\":\"from the provider\"}");

        assertThat(get(REVERSAL)).isEqualTo(json(status, "{\"status\":\"from the provider\"}"));
        assertThat(received()).containsExactly(toProvider("/responses/client-1"), toProvider("/transactions/ref-0"),
                toProvider("/transactions/ref-1/reversals", "{\"type\":\"reversal\"}"));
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
        assertThat(ZEEBE.messages().getFirst().variables()).containsEntry("transactionFailed", true).doesNotContainKey("transferState");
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
        assertThat(received()).isEmpty();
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
    @ValueSource(strings = { "/bills/payment/callback", "/links/callback" })
    void today_aCallbackWithAnUnknownIdIsNotAnnounced(String path) {
        assertThat(callBack(path, FAILED)).isEqualTo("500 " + STACK_TRACE);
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
        assertThat(callBack("/transfer/callback", COMPLETED)).isEqualTo("500 " + STACK_TRACE);
        sent("billsPayment", 200);

        assertThat(callBack("/transfer/callback", COMPLETED)).isEqualTo("200");
        assertThat(messages()).containsExactly("transfer-message " + transactionId, "transferResponse " + transactionId);

        assertThat(callBack("/transfer/callback", FAILED)).isEqualTo("200");
        assertThat(ZEEBE.messages()).hasSize(3);
        assertThat(ZEEBE.messages().getLast().variables()).containsEntry("transactionFailed", true);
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
    void today_aReversalWithoutAnAnswerAndALinkWithoutItsReferenceToo() {
        answer(PROVIDER, "/mm/responses/.*", 200, "{\"link\":\"transactions/ref-0\"}");
        answer(PROVIDER, "/mm/transactions/ref-0", 200, "{\"transactionReference\":\"ref-1\"}");
        noAnswer(PROVIDER, ".*/reversals");
        assertThat(get(REVERSAL)).isEqualTo("200 " + STACK_TRACE);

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

    // What the caller sends along

    @Test
    void today_theCallersQueryGoesToTheProvider() {
        answer(PROVIDER, 200, "[]");

        get("/account/bills" + ACCOUNT + "?limit=5");

        assertThat(requests(PROVIDER).getFirst().getUrl()).endsWith("/bills?limit=5");
    }

    @ParameterizedTest
    @CsvSource({ "/bills/payment, a random one, https://gsma.example/bills/payment/callback",
            "/links, a random one, https://gsma.example/links/callback", "/account/debitmandate/msisdn/1, the caller's, " })
    void today_onlyAMandateKeepsTheCallersId(String path, String id, String callback) {
        answer(PROVIDER, 202, state("\"status\":\"pending\""));

        send("POST", path, CHANNEL_REQUEST, "X-CorrelationID", "the caller's");

        LoggedRequest sent = requests(PROVIDER).getFirst();
        assertThat(sent.getHeader("X-CorrelationID").replaceAll("[0-9a-f-]{36}", "a random one")).isEqualTo(id);
        assertThat(sent.getHeader("X-Callback-URL")).isEqualTo(callback);
    }
}
