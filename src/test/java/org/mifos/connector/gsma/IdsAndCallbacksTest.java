package org.mifos.connector.gsma;

import static com.github.tomakehurst.wiremock.client.WireMock.any;
import static com.github.tomakehurst.wiremock.client.WireMock.anyUrl;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.http.Request;
import com.github.tomakehurst.wiremock.stubbing.ServeEvent;
import io.camunda.zeebe.client.ZeebeClient;
import io.grpc.Status;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mifos.connector.common.worker.WorkerHarness;
import org.mifos.connector.common.worker.WorkerHarness.Message;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.convention.TestBean;

@SpringBootTest(properties = "camel.host=https://gsma.example")
class IdsAndCallbacksTest {

    private static final WorkerHarness ZEEBE = new WorkerHarness();
    /** The token endpoint, the provider and channel. */
    private static final WireMockServer SERVER = new WireMockServer(options().dynamicPort());

    static {
        SERVER.start();
    }

    @TestBean
    private ZeebeClient zeebeClient;

    @Value("${camel.server-port}")
    private int port;

    static ZeebeClient zeebeClient() {
        return ZEEBE.client();
    }

    @DynamicPropertySource
    static void hostsAndPort(DynamicPropertyRegistry registry) {
        int free = freePort();
        registry.add("camel.server-port", () -> free);
        registry.add("gsma.auth.host", () -> SERVER.baseUrl() + "/token");
        registry.add("gsma.api.host", () -> SERVER.baseUrl() + "/mm");
        registry.add("gsma.api.channel", SERVER::baseUrl);
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @BeforeEach
    void answers() {
        SERVER.resetAll();
        ZEEBE.clear();
        SERVER.stubFor(any(anyUrl()).willReturn(okJson("{\"serverCorrelationId\":\"s-1\",\"status\":\"pending\"}")));
        SERVER.stubFor(any(urlPathEqualTo("/token")).willReturn(okJson("{\"accessToken\":\"token-1\",\"expiresIn\":0}")));
    }

    private static Map<String, Object> job() {
        return Map.of("transactionId", "tx-1", "isRtpRequest", false, "channelRequest", """
                {"payer":{"partyIdInfo":{"partyIdType":"MSISDN","partyIdentifier":"+27710101999"}},
                 "payee":{"partyIdInfo":{"partyIdType":"ACCOUNT_ID","partyIdentifier":"24450523"}},
                 "amount":{"amount":"100.10","currency":"USD"}}""", "gsmaChannelRequest", "{\"receivingLei\":\"bluebank\"}");
    }

    /** The one request that a run of this step sends, to the provider or to channel. */
    private static Request sent(String jobType) {
        SERVER.resetRequests();
        ZEEBE.run(jobType, job());
        List<Request> sent = SERVER.getAllServeEvents().stream().map(event -> (Request) event.getRequest())
                .filter(request -> !request.getUrl().equals("/token")).toList();
        assertThat(sent).hasSize(1);
        return sent.getFirst();
    }

    private int callBack(String path, String state) {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString("{\"serverCorrelationId\":\"s-1\"," + state + "}")).build();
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
        assertThat(sent("initiateTransfer").getHeader("X-CorrelationID")).isEqualTo("tx-1");
        assertThat(sent("initiateTransfer").getHeader("X-CorrelationID")).isEqualTo("tx-1");
    }

    @Test
    void aLinkCarriesTheTransactionId() {
        assertThat(sent("createAccountLink").getHeader("X-CorrelationID")).isEqualTo("tx-1");
        assertThat(sent("createAccountLink").getHeader("X-CorrelationID")).isEqualTo("tx-1");
    }

    @ParameterizedTest
    @CsvSource({ "billsPayment, https://gsma.example/bills/payment/callback/tx-1",
            "createAccountLink, https://gsma.example/links/callback/tx-1" })
    void theCallbackAddressEndsInOurId(String jobType, String address) {
        assertThat(sent(jobType).getHeader("X-Callback-URL")).isEqualTo(address);
    }

    @ParameterizedTest
    @CsvSource({ "initiateTransfer", "billsPayment" })
    void theStepThatSendsKeepsTheProvidersId(String jobType) {
        assertThat(ZEEBE.run(jobType, job()).completed()).containsEntry("serverCorrelationId", "s-1");
    }

    @ParameterizedTest
    @CsvSource({ "/bills/payment/callback/tx-1, transferResponse", "/links/callback/tx-1, linkResponse" })
    void aCallbackNeedsNothingFromTheCopyThatSent(String path, String message) {
        SERVER.stubFor(any(urlPathEqualTo("/mm/responses/tx-1")).willReturn(okJson("{\"link\":\"links/l-1\"}")));
        SERVER.stubFor(any(urlPathEqualTo("/mm/links/l-1")).willReturn(okJson("{\"linkReference\":\"link-1\"}")));

        assertThat(callBack(path, "\"status\":\"completed\"")).isEqualTo(200);
        assertThat(ZEEBE.messages()).extracting(sent -> sent.name() + " " + sent.correlationKey()).contains(message + " tx-1");
    }

    @Test
    void aRepeatedCallbackIsFine() {
        ZEEBE.failMessages(Status.Code.ALREADY_EXISTS);

        assertThat(callBack("/bills/payment/callback/tx-1", "\"status\":\"failed\",\"error\":{}")).isEqualTo(200);
    }

    @Test
    void aCallbackWaitsForTheWorkflow() {
        callBack("/bills/payment/callback/tx-1", "\"status\":\"failed\",\"error\":{}");

        assertThat(ZEEBE.messages()).extracting(Message::messageId, Message::timeToLive)
                .containsExactly(tuple("tx-1-transferResponse", Duration.ofMinutes(5)));
    }

    @Test
    void theStatusCheckReadsTheIdFromTheWorkflow() {
        ZEEBE.run("transactionState", job());
        assertThat(SERVER.getAllServeEvents()).isEmpty();

        ZEEBE.run("transactionState", with("serverCorrelationId", "s-1"));
        assertThat(SERVER.getAllServeEvents()).extracting(ServeEvent::getRequest).extracting(Request::getUrl)
                .containsExactly("/channel/requeststates/s-1");
    }

    private static Map<String, Object> with(String name, Object value) {
        Map<String, Object> job = new HashMap<>(job());
        job.put(name, value);
        return job;
    }
}
