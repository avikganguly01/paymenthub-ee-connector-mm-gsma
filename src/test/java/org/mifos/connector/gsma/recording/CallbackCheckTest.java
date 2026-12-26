package org.mifos.connector.gsma.recording;

import static org.assertj.core.api.Assertions.assertThat;

import io.grpc.Status;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mifos.connector.common.worker.WorkerHarness.Message;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

/** A callback for a bill or a link: the workflow hears what the provider has stored, not what the callback says. */
@ExtendWith(OutputCaptureExtension.class)
class CallbackCheckTest extends GsmaRecording {

    private static final String BILL = "/bills/payment/callback/";
    private static final String LINK = "/links/callback/";

    private HttpResponse<String> callBack(String path, String status) {
        return send("PUT", path + transactionId, state("\"status\":\"" + status + "\",\"error\":{\"errorDescription\":\"Jane\"}"));
    }

    private void isNotYet(String... paths) {
        for (String path : paths) {
            for (String said : List.of("completed", "failed")) {
                HttpResponse<String> response = callBack(path, said);

                assertThat(response.statusCode()).isEqualTo(503);
                assertThat(response.body()).isEmpty();
            }
        }
        assertThat(messages()).isEmpty();
    }

    @Test
    void aCallbackForAnUnknownPaymentIsNotAnnounced() {
        answer(PROVIDER, 404, "{}");

        isNotYet(BILL, LINK);
    }

    @Test
    void noAnswerMeansNotYet() {
        answer(PROVIDER, 500, SERVER_ERROR);
        isNotYet(BILL, LINK);

        noAnswer(PROVIDER, ".*");
        isNotYet(BILL, LINK);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            things/1 | {"status":"pending"}
            things/1 | {"status":"failed"}
            things/1 | {"message":"Jane"}
            errors/1 | {"errorCategory":"BusinessRule","errorCode":"DuplicateRequest"}
            errors/1 | {"status":500}
            """)
    void anOpenOrUnclearResultMeansNotYet(String link, String body) {
        providerStores(link, body);

        isNotYet(BILL, LINK);
    }

    @ParameterizedTest
    @ValueSource(strings = { "{\"billPaymentStatus\":\"pending\"}", "{\"billPaymentStatus\":\"failed\",\"amountPaid\":\"1\"}" })
    void aBillThatIsNotCalledPaidIsNotAnnounced(String payment) {
        providerStores("payments/p-1", payment);

        isNotYet(BILL);
    }

    @ParameterizedTest
    @ValueSource(strings = { "completed", "failed" })
    void theProvidersResultCounts(String said) {
        providerStores("payments/p-1", "{\"amountPaid\":\"100.10\"}");
        assertThat(callBack(BILL, said).statusCode()).isEqualTo(200);
        providerStores("links/l-1", "{\"linkReference\":\"link-1\"}");
        assertThat(callBack(LINK, said).statusCode()).isEqualTo(200);

        Map<String, Object> paid = Map.of("transactionFailed", false, "transferState", "COMMITTED");
        assertThat(ZEEBE.messages()).extracting(Message::variables).containsExactly(paid, paid,
                Map.of("linkCreationFailed", false, "linkReference", "link-1"));
    }

    @ParameterizedTest
    @ValueSource(strings = { "completed", "failed" })
    void aConfirmedFailureIsAFailure(String said) {
        providerStores("errors/e-1", REFUSAL);

        assertThat(callBack(BILL, said).statusCode()).isEqualTo(200);
        assertThat(callBack(LINK, said).statusCode()).isEqualTo(200);

        assertThat(ZEEBE.messages()).extracting(Message::variables).containsExactly(
                Map.of("transactionFailed", true, "errorInformation", "Not enough money"),
                Map.of("linkCreationFailed", true, "errorInformation", "Not enough money"));
    }

    @ParameterizedTest
    @ValueSource(strings = { "\"\"", "null" })
    void aFailureWithoutADescriptionHasItsCode(String description) {
        providerStores("errors/e-1", "{\"errorCategory\":\"BusinessRule\",\"errorCode\":\"x\",\"errorDescription\":" + description + "}");

        callBack(BILL, "failed");

        assertThat(ZEEBE.messages()).singleElement().extracting(Message::variables)
                .isEqualTo(Map.of("transactionFailed", true, "errorInformation", "x"));
    }

    @ParameterizedTest
    @ValueSource(strings = { BILL, LINK })
    void aPendingCallbackAsksNothing(String path) {
        assertThat(callBack(path, "pending").statusCode()).isEqualTo(200);

        assertThat(received()).isEmpty();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            /bills/payment/callback/ | payments/p-1 | {"amountPaid":"100.10"}
            /links/callback/         | links/l-1    | {"linkReference":"link-1"}
            /bills/payment/callback/ | errors/e-1   | {"errorCategory":"BusinessRule","errorCode":"InsufficientFunds"}
            /links/callback/         | errors/e-1   | {"errorCategory":"BusinessRule","errorCode":"InsufficientFunds"}
            """)
    void aMessageThatZeebeDoesNotTakeIsStillAnError(String path, String link, String body) {
        providerStores(link, body);
        ZEEBE.failMessages(Status.Code.UNAVAILABLE);

        assertThat(callBack(path, "completed").statusCode()).isEqualTo(500);
    }

    @Test
    void anUnconfirmedCallbackIsOneLineInTheLog(CapturedOutput log) {
        providerStores("things/1", "{\"message\":\"Jane\"}");

        callBack(BILL, "completed");

        assertThat(log.getOut().lines()).filteredOn(line -> line.contains(transactionId)).singleElement().asString()
                .contains("is not confirmed: The provider made a payment");
        assertThat(log.getAll()).doesNotContain("Jane", "\tat ");
    }
}
