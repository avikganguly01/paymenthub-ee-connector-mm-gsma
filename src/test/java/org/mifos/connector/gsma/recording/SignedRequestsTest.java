package org.mifos.connector.gsma.recording;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.test.context.TestPropertySource;
import org.springframework.web.client.RestClient;

/** The provider and the callers of these paths don't sign, also where the workflows' other services do. */
@TestPropertySource(properties = "security.jws.enable=true")
class SignedRequestsTest extends GsmaRecording {

    @ParameterizedTest
    @CsvSource({ "GET, /, 200", "GET, /account/authcode/msisdn/1, 201", "GET, /account/bills/msisdn/1, 200", "POST, /bills/payment, 201",
            "POST, /links, 201", "POST, /account/debitmandate/msisdn/1, 201", "GET, /transaction/reverse/client-1, 201",
            "PUT, /bills/payment/callback/client-1, 200", "PUT, /links/callback/client-1, 200", "HEAD, /transaction/reverse/client-1, 405",
            "DELETE, /links, 405", "GET, /nothing, 404" })
    void noSignatureIsAskedFor(String method, String path, int status) {
        answer(PROVIDER, 201, "{\"authorisationCode\":\"c\",\"mandateReference\":\"m\",\"transactionReference\":\"r\"}");
        answer(PROVIDER, "/mm/accounts/.*/bills", 200, "[]");
        answer(PROVIDER, "/mm/responses/.*", 200, "{\"link\":\"transactions/ref-0\"}");
        answer(PROVIDER, "/mm/transactions/ref-0", 200, "{\"transactionReference\":\"r\"}");

        if (method.equals("PUT")) {
            providerStores("errors/e-1", REFUSAL);
        }

        String body = switch (method) {
            case "POST" -> CHANNEL_REQUEST;
            case "PUT" -> "{\"status\":\"failed\"}";
            default -> "";
        };

        assertThat(send(method, path, body).statusCode()).isEqualTo(status);
    }

    @Test
    void healthStillAnswers() {
        String port = environment.getRequiredProperty("local.management.port");

        assertThat(RestClient.create("http://localhost:" + port).get().uri("/actuator/health/liveness").retrieve().body(String.class))
                .isEqualTo("{\"status\":\"UP\"}");
    }
}
