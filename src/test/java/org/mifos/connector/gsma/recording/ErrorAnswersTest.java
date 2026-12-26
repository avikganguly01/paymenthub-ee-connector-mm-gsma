package org.mifos.connector.gsma.recording;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.any;
import static com.github.tomakehurst.wiremock.client.WireMock.anyUrl;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.Socket;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

@ExtendWith(OutputCaptureExtension.class)
class ErrorAnswersTest extends GsmaRecording {

    private static final String DONE = "{\"status\":\"failed\"}";

    @ParameterizedTest
    @CsvSource({ "GET, /account/authcode/msisdn/1", "GET, /account/bills/msisdn/1", "POST, /bills/payment",
            "GET, /transaction/reverse/client-1" })
    void aFaultIsAnsweredWithAnEmptyBody(String method, String path) {
        noAnswer(PROVIDER, ".*");

        HttpResponse<String> answer = send(method, path, method.equals("POST") ? CHANNEL_REQUEST : "");

        assertThat(answer.statusCode()).isEqualTo(500);
        assertThat(answer.body()).isEmpty();
    }

    @ParameterizedTest
    @CsvSource({ "POST, /bills/payment", "POST, /links", "POST, /account/debitmandate/msisdn/1", "PUT, /bills/payment/callback/client-1",
            "PUT, /links/callback/client-1" })
    void anUnreadableRequestLeavesNothingBehind(String method, String path, CapturedOutput log) {
        for (String body : new String[] { "{\"payer\":Jane", "", "null" }) {
            HttpResponse<String> answer = send(method, path, body);

            assertThat(answer.statusCode()).isEqualTo(500);
            assertThat(answer.body()).isEmpty();
        }
        assertThat(received()).isEmpty();
        assertThat(messages()).isEmpty();
        assertThat(log.getAll()).doesNotContain("Jane");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            GET    | /nothing                      | 404 | No matching path found
            GET    | /actuator/health              | 404 | No matching path found
            POST   | /links/callback               | 404 | No matching path found
            DELETE | /links                        | 405 | Method not allowed
            PATCH  | /                             | 405 | Method not allowed
            GET    | /bills/payment                | 405 | Method not allowed
            POST   | /account/bills/msisdn/1       | 405 | Method not allowed
            HEAD   | /                             | 405 | ''
            HEAD   | /account/authcode/msisdn/1    | 405 | ''
            HEAD   | /account/authcode/msisdn/1/   | 405 | ''
            HEAD   | /account/bills/msisdn/1       | 405 | ''
            HEAD   | /account/billcompanies/msisdn/1 | 405 | ''
            HEAD   | /transaction/reverse/client-1 | 405 | ''
            """)
    void anythingElseIsRefused(String method, String path, int status, String body) {
        HttpResponse<String> answer = send(method, path, "");

        assertThat(answer.statusCode()).isEqualTo(status);
        assertThat(answer.body()).isEqualTo(body);
        assertThat(answer.headers().firstValue("Content-Type")).hasValue("text/plain");
        assertThat(received()).isEmpty();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = { "text/plain", "application/xml", "application/x-www-form-urlencoded",
            "multipart/form-data; boundary=x", "garbage" })
    void theBodyIsReadWhateverItsContentTypeSays(String type) {
        answer(PROVIDER, 202, state("\"status\":\"pending\""));

        assertThat(send("POST", "/bills/payment", CHANNEL_REQUEST, "Content-Type", type, "Accept", "application/xml").statusCode())
                .isEqualTo(202);
        providerStores("errors/e-1", REFUSAL);
        assertThat(send("PUT", "/bills/payment/callback/" + transactionId, DONE, "Content-Type", type).statusCode()).isEqualTo(200);
        assertThat(messages()).containsExactly("transferResponse " + transactionId);
    }

    @ParameterizedTest
    @CsvSource({ "POST, /, 200", "POST, /links/, 202", "POST, /account/debitmandate/msisdn/1/, 202",
            "PUT, /links/callback/client-1/, 200" })
    void aSlashAtTheEndDoesNotMatter(String method, String path, int status) {
        answer(PROVIDER, 202, state("\"status\":\"pending\""));
        if (method.equals("PUT")) {
            providerStores("errors/e-1", REFUSAL);
        }

        assertThat(send(method, path, method.equals("PUT") ? DONE : CHANNEL_REQUEST).statusCode()).isEqualTo(status);
    }

    @Test
    void aSlashInAnIdentifierStaysPartOfIt() {
        answer(PROVIDER, 200, "[]");

        assertThat(send("GET", "/account/bills/account_id/a%2Fb", "").statusCode()).isEqualTo(200);
        assertThat(received()).containsExactly(toProvider("/accounts/account_id/a/b/bills"));
    }

    @Test
    void anAddressNeverReachesTheLog(CapturedOutput log) throws IOException {
        send("GET", "/account/bills/msisdn/27710101999/more", "");
        // a character that no address may have
        try (Socket socket = new Socket("localhost", environment.getRequiredProperty("local.server.port", Integer.class))) {
            socket.getOutputStream().write("GET /account/bills/msisdn/27710101999| HTTP/1.1\r\nHost: x\r\n\r\n".getBytes(US_ASCII));
            socket.getInputStream().readAllBytes();
        }

        assertThat(log.getAll()).doesNotContain("27710101999");
    }

    @Test
    void anAnswerHasOnlyItsOwnHeaders() {
        PROVIDER.stubFor(any(anyUrl()).willReturn(aResponse().withStatus(201).withHeader("Content-Type", "application/json")
                .withHeader("X-Of-Provider", "1").withBody("{\"authorisationCode\":\"code-1\"}")));

        assertThat(send("GET", "/account/authcode/msisdn/1", "", "X-Of-Caller", "1").headers().map()).containsOnlyKeys("content-type",
                "content-length", "date");
    }
}
