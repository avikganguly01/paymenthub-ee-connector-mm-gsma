package org.mifos.connector.gsma.provider;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.any;
import static com.github.tomakehurst.wiremock.client.WireMock.anyUrl;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.http.Fault;
import com.github.tomakehurst.wiremock.stubbing.ServeEvent;
import com.github.tomakehurst.wiremock.verification.LoggedRequest;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.assertj.core.util.Throwables;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mifos.connector.GsmaConnectorApplication;
import org.mifos.connector.common.gsma.dto.LinksDTO;
import org.mifos.connector.common.worker.CannotRetryException;
import org.mifos.connector.common.worker.TransactionFailedException;
import org.mifos.connector.common.worker.TryAgainException;
import org.mifos.connector.gsma.config.ConnectorCamelProperties;
import org.mifos.connector.gsma.config.GsmaProperties;
import org.mifos.connector.gsma.provider.ProviderClient.Answer;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.web.client.RestClientResponseException;

@ExtendWith(OutputCaptureExtension.class)
class ProviderClientTest {

    private static final String PHONE = "+27710101999";
    private static final String CREATED = "{\"transactionReference\":\"ref-1\"}";
    private static final String DUPLICATE = error("BusinessRule", "DuplicateRequest");
    private static final String REFUSAL = error("BusinessRule", "InsufficientFunds");
    private static final WireMockServer PROVIDER = new WireMockServer(options().dynamicPort());

    static {
        PROVIDER.start();
    }

    private final ProviderClient client = client();

    @AfterAll
    static void stop() {
        PROVIDER.stop();
    }

    @BeforeEach
    void forgetEarlierTests() {
        PROVIDER.resetAll();
        answerToken("token-1");
    }

    private static ProviderClient client() {
        String host = PROVIDER.baseUrl();
        GsmaProperties gsma = new GsmaProperties(new GsmaProperties.Api(host + "/mm", "/accounts", ""),
                new GsmaProperties.Auth(host + "/token", "made-up-key", "made-up-secret"));
        ConnectorCamelProperties camel = new ConnectorCamelProperties("", 0, false);
        var json = new GsmaConnectorApplication().objectMapper();
        return new ProviderClient(gsma, camel, new AccessTokens(gsma, camel, json), json);
    }

    /** The provider's text names the customer, as it may in real life. */
    private static String error(String category, String code) {
        return "{\"errorCategory\":\"%s\",\"errorCode\":\"%s\",\"errorDescription\":\"Account %s\"}".formatted(category, code, PHONE);
    }

    private static void answerToken(String token) {
        answer("/token", 200, "{\"accessToken\":\"" + token + "\",\"expiresIn\":3600}");
    }

    private static void answer(String url, int status, String body) {
        PROVIDER.stubFor(any(urlEqualTo(url)).willReturn(aResponse().withStatus(status).withBody(body)));
    }

    private static void answerPayment(int status, String body) {
        answer("/mm/payments", status, body);
    }

    private static void store(String link, String result) {
        answer("/mm/responses/id-1", 200, "{\"link\":\"" + link + "\"}");
        answer("/mm/" + link, 200, result);
    }

    private Answer pay() {
        return client.post("id-1", null, Map.of("payer", PHONE), "/payments");
    }

    private static List<LoggedRequest> requests() {
        return PROVIDER.getAllServeEvents().reversed().stream().map(ServeEvent::getRequest)
                .filter(request -> !request.getUrl().equals("/token")).toList();
    }

    private static List<String> asked() {
        return requests().stream().map(LoggedRequest::getUrl).toList();
    }

    /** Zeebe tries the step again, and its incident names no customer. */
    private static Throwable isUnclear(ThrowingCallable call) {
        Throwable fault = catchThrowable(call);
        assertThat(fault).isInstanceOf(TryAgainException.class);
        assertThat(Throwables.getStackTrace(fault)).doesNotContain(PHONE.substring(1));
        return fault;
    }

    private static void isRefused(ThrowingCallable call, String errorCode) {
        assertThatThrownBy(call).isInstanceOfSatisfying(TransactionFailedException.class, refusal -> assertThat(refusal.variables())
                .isEqualTo(Map.of("errorCode", errorCode, "errorInformation", "Account " + PHONE)));
    }

    @ParameterizedTest
    @ValueSource(ints = { 200, 201 })
    void aCreatedObjectIsFinished(int status) {
        answerPayment(status, CREATED);

        assertThat(pay()).isEqualTo(new Answer(true, status, CREATED, null));
        client.post("id-1", "https://gsma.example/callback/id-1", Map.of(), "/payments");
        assertThat(requests()).extracting(request -> request.getHeader("X-Callback-URL")).containsExactly(null,
                "https://gsma.example/callback/id-1");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            200 | {"serverCorrelationId":"s-1","status":"pending"} | s-1
            201 | {"serverCorrelationId":"s-1","status":"pending"} | s-1
            202 | {"serverCorrelationId":"s-1","status":"pending"} | s-1
            200 | {"status":"pending"}                             |
            200 | {"status":"Completed"}                           |
            202 | ''                                               |
            """)
    void anAcceptedRequestIsNotFinished(int status, String body, String serverCorrelationId) {
        answerPayment(status, body);

        assertThat(pay()).isEqualTo(new Answer(false, status, body, serverCorrelationId));
    }

    @Test
    void aDuplicateIsTheFirstAnswer() {
        answerPayment(400, DUPLICATE);
        store("payments/ref-1", CREATED);

        assertThat(pay()).isEqualTo(new Answer(true, 201, CREATED, null));
        assertThat(asked()).containsExactly("/mm/payments", "/mm/responses/id-1", "/mm/payments/ref-1");
    }

    @Test
    void aDuplicateWithoutAResultIsStillRunning() {
        answerPayment(400, DUPLICATE);

        assertThat(pay()).isEqualTo(new Answer(false, 202, DUPLICATE, null));
    }

    @ParameterizedTest
    @ValueSource(strings = { "pending", "completed" })
    void aRepeatIsNotRefusedWhileTheFirstRequestIsRunning(String status) {
        String first = "{\"serverCorrelationId\":\"s-1\",\"status\":\"" + status + "\"}";
        store("requeststates/s-1", first);
        for (String second : List.of(DUPLICATE, REFUSAL)) {
            answerPayment(400, second);

            assertThat(pay()).isEqualTo(new Answer(false, 202, first, "s-1"));
        }
        assertThat(client.firstAnswer("id-1")).isEmpty();
        assertThat(isUnclear(() -> client.result(String.class, "id-1"))).hasMessageContaining("id-1");
    }

    @Test
    void aDuplicateThatFailedIsARefusal() {
        answerPayment(400, DUPLICATE);
        store("errors/e-1", REFUSAL);

        isRefused(this::pay, "InsufficientFunds");
        assertThat(answerBehind(catchThrowable(this::pay))).isEqualTo("400 " + REFUSAL);
    }

    /** The payment may have been made, so a problem with the question about it is no refusal. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            500 | {}                            | 200 | {"transactionReference":"ref-1"}
            400 | {"errorCategory":"BusinessRule","errorCode":"RateLimitError"} | 200 | {"transactionReference":"ref-1"}
            401 | {}                            | 200 | {"transactionReference":"ref-1"}
            200 | {}                            | 200 | {"transactionReference":"ref-1"}
            200 | <html></html>                 | 200 | {"transactionReference":"ref-1"}
            200 | {"link":"payments/ref-1"}     | 404 | {"errorCategory":"Identification","errorCode":"IdentifierError"}
            200 | {"link":"payments/ref-1"}     | 500 | {}
            200 | {"link":"payments/ref-1"}     | 200 | {}
            200 | {"link":"payments/ref-1"}     | 200 | {"errorCategory":"BusinessRule","errorCode":"InsufficientFunds"}
            200 | {"link":"errors/e-1"}         | 200 | {}
            200 | {"link":"errors/e-1"}         | 200 | {"errorCategory":"BusinessRule","errorCode":"DuplicateRequest"}
            200 | {"link":"errors/e-1"}         | 200 | {"errorCategory":"Internal","errorCode":"GenericError"}
            """)
    void anUnreadableFirstAnswerIsUnclear(int status, String link, int resultStatus, String result) {
        for (String second : List.of(DUPLICATE, REFUSAL)) {
            answerPayment(400, second);
            answer("/mm/responses/id-1", status, link);
            answer("/mm/payments/ref-1", resultStatus, result);
            answer("/mm/errors/e-1", resultStatus, result);

            assertThat(isUnclear(this::pay)).hasMessageContaining("id-1").hasNoCause();
        }
    }

    @ParameterizedTest
    @CsvSource({ "400, BusinessRule, InsufficientFunds", "400, Validation, FormatError", "404, Identification, IdentifierError" })
    void aClearNoIsARefusal(int status, String category, String code) {
        answer("/mm/payments", status, error(category, code));

        isRefused(this::pay, code);
        isRefused(() -> client.get(String.class, "/payments"), code);
        assertThat(answerBehind(catchThrowable(this::pay))).isEqualTo(status + " " + error(category, code));
    }

    /** The first request took the money, its answer was lost, and now there is too little left. */
    @Test
    void aRepeatThatIsRefusedIsTheFirstAnswerToo() {
        answerPayment(400, REFUSAL);
        store("payments/ref-1", CREATED);

        assertThat(pay()).isEqualTo(new Answer(true, 201, CREATED, null));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            400 | <html>Bad Request</html>
            400 | {"errorCategory":"BusinessRule"}
            400 | {"errorCategory":"Internal","errorCode":"GenericError"}
            404 | {"error":"Not Found"}
            401 | {"errorCategory":"Validation","errorCode":"FormatError"}
            403 | {"errorCategory":"BusinessRule","errorCode":"InsufficientFunds"}
            409 | {"errorCategory":"BusinessRule","errorCode":"DuplicateRequest"}
            500 | {"errorCategory":"BusinessRule","errorCode":"InsufficientFunds"}
            503 | ''
            302 | ''
            """)
    void anythingElseIsUnclear(int status, String body) {
        answerPayment(status, body);

        Throwable fault = isUnclear(this::pay);
        assertThat(fault).hasMessage("Unclear answer from the provider to request id-1: HTTP " + status);
        assertThat(answerBehind(fault)).isEqualTo(status + " " + body);
        assertThat(isUnclear(() -> client.get(String.class, "/payments"))).hasMessageContaining(String.valueOf(status));
    }

    @ParameterizedTest
    @ValueSource(strings = { "", "<html></html>", "[]", "{}", "{\"serverCorrelationId\":\"s-1\",\"status\":\"failed\"}",
            "{\"status\":\"Failed\"}", "{\"errorCategory\":\"BusinessRule\",\"errorCode\":\"InsufficientFunds\"}" })
    void aSuccessThatShowsNoResultIsUnclear(String body) {
        answerPayment(200, body);

        assertThat(isUnclear(this::pay)).hasMessageContainingAll("id-1", "200").hasNoCause();
    }

    @Test
    void anErrorIsNotTheObjectThatWasAskedFor() {
        answerPayment(200, REFUSAL);

        isUnclear(() -> client.get(String.class, "/payments"));
    }

    @Test
    void aLostAnswerIsUnclear() {
        PROVIDER.stubFor(any(anyUrl()).atPriority(9).willReturn(aResponse().withFault(Fault.EMPTY_RESPONSE)));

        assertThat(isUnclear(this::pay)).hasMessageContaining("id-1");
        assertThat(asked()).containsExactly("/mm/payments");
        isUnclear(() -> client.get(String.class, "/accounts/{id}", PHONE));

        PROVIDER.stubFor(any(urlEqualTo("/token")).willReturn(aResponse().withFault(Fault.EMPTY_RESPONSE)));
        assertThat(isUnclear(() -> client().get(String.class, "/payments"))).hasMessageStartingWith("The provider gave no access token")
                .hasMessageNotContaining("/token");
    }

    private static String answerBehind(Throwable fault) {
        RestClientResponseException answer = (RestClientResponseException) fault.getCause();
        return answer.getStatusCode().value() + " " + answer.getResponseBodyAsString();
    }

    @Test
    void anExpiredTokenIsFetchedAgainNextTime() {
        answerPayment(401, "{}");
        isUnclear(this::pay);
        answerToken("token-2");
        answerPayment(201, CREATED);

        pay();
        pay();

        assertThat(requests()).extracting(request -> request.getHeader("Authorization")).containsExactly("Bearer token-1", "Bearer token-2",
                "Bearer token-2");
    }

    @ParameterizedTest
    @CsvSource({ "401, made-up-secret", "200, made-up-secret", "200, {}", "200, null" })
    void withoutATokenNothingIsSent(int status, String body) {
        answer("/token", status, body);

        assertThat(Throwables.getStackTrace(isUnclear(this::pay))).doesNotContain("made-up");
        assertThat(asked()).isEmpty();
    }

    @Test
    void theDateIsTodays() {
        answerPayment(201, CREATED);

        pay();
        Instant between = Instant.now();
        pay();

        List<Instant> dates = requests().stream().map(request -> Instant.parse(request.getHeader("X-Date"))).toList();
        assertThat(dates.getFirst()).isBetween(between.minusSeconds(60), between);
        assertThat(dates.getLast()).isBetween(between, between.plusSeconds(60));
    }

    @Test
    void theFirstAnswerIsTheStoredObject() {
        answer("/mm/responses/id-1", 404, "{}");
        assertThat(client.firstAnswer("id-1")).isEmpty();
        assertThat(answerBehind(isUnclear(() -> client.result(String.class, "id-1")))).isEqualTo("404 {}");

        store("links/l-1", "{\"linkReference\":\"link-1\",\"more\":1}");
        assertThat(client.firstAnswer("id-1")).contains("{\"linkReference\":\"link-1\",\"more\":1}");
        assertThat(client.result(LinksDTO.class, "id-1").getLinkReference()).isEqualTo("link-1");
        assertThat(client.get(LinksDTO.class, "/links/{id}", "l-1").getLinkReference()).isEqualTo("link-1");
    }

    @Test
    void aLinkMayStartWithASlash() {
        answer("/mm/responses/id-1", 200, "{\"link\":\"/transactions/ref-1\"}");
        answer("/mm/transactions/ref-1", 200, CREATED);

        assertThat(client.firstAnswer("id-1")).contains(CREATED);
    }

    @ParameterizedTest
    @ValueSource(strings = { "https://elsewhere.example/x", "//elsewhere.example/x", "https:elsewhere", "/ not a link", "", "/" })
    void aLinkStaysAtTheProvider(String link) {
        PROVIDER.stubFor(any(anyUrl()).atPriority(9).willReturn(aResponse().withBody(CREATED)));
        answer("/mm/responses/id-1", 200, "{\"link\":\"" + link + "\"}");

        assertThat(isUnclear(() -> client.firstAnswer("id-1"))).hasMessageContaining("no link to follow")
                .hasMessageNotContaining("elsewhere");
        assertThat(asked()).containsExactly("/mm/responses/id-1");
    }

    @Test
    void anIdentifierStaysInItsPlace() {
        PROVIDER.stubFor(any(anyUrl()).atPriority(9).willReturn(aResponse().withBody(CREATED)));

        client.get(String.class, "/accounts/{type}/{id}/bills", "msisdn", PHONE);
        client.get(String.class, "/accounts/{type}/{id}/bills", "alias", "a/b?c;d#e%2F");
        for (String identifier : List.of("", ".", "..", "../x")) {
            assertThatThrownBy(() -> client.get(String.class, "/accounts/{type}/{id}/bills", "alias", identifier))
                    .isInstanceOf(CannotRetryException.class);
        }

        assertThat(asked()).containsExactly("/mm/accounts/msisdn/%2B27710101999/bills", "/mm/accounts/alias/a%2Fb%3Fc%3Bd%23e%252F/bills");
    }

    @Test
    void noTokenIsLogged(CapturedOutput log) {
        answerPayment(201, CREATED);
        pay();
        answerPayment(400, REFUSAL);
        catchThrowable(this::pay);
        answerPayment(401, "{}");
        catchThrowable(this::pay);

        assertThat(log).doesNotContain("token-1", "made-up", PHONE.substring(1));
    }
}
