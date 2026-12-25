package org.mifos.connector.gsma.recording;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.any;
import static com.github.tomakehurst.wiremock.client.WireMock.urlMatching;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.http.Fault;
import com.github.tomakehurst.wiremock.stubbing.ServeEvent;
import com.github.tomakehurst.wiremock.verification.LoggedRequest;
import io.camunda.zeebe.client.ZeebeClient;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.mifos.connector.common.worker.WorkerHarness;
import org.mifos.connector.common.worker.WorkerHarness.Message;
import org.mifos.connector.common.worker.WorkerHarness.Outcome;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.convention.TestBean;
import org.springframework.util.ClassUtils;
import org.springframework.web.util.UriUtils;

/**
 * Runs the whole connector with a stand-in for Zeebe and one each for the provider, its token endpoint and channel. The
 * tests record what the connector sends, answers and tells the workflow. They were made from the Camel routes, so that
 * replacing those can be shown to change nothing, and must not depend on Camel to compile. A test whose name starts
 * with today_ records something that is meant to change.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = { "camel.host=https://gsma.example",
        "gsma.auth.client-key=key", "gsma.auth.client-secret=secret" })
abstract class GsmaRecording {

    static final WorkerHarness ZEEBE = new WorkerHarness();
    static final WireMockServer TOKENS = new WireMockServer(options().dynamicPort());
    static final WireMockServer PROVIDER = new WireMockServer(options().dynamicPort());
    /** As in a real installation, over HTTPS with a certificate that it signed itself. */
    static final WireMockServer CHANNEL = new WireMockServer(options().dynamicPort().dynamicHttpsPort());

    static final String CHANNEL_REQUEST = """
            {"payer":{"partyIdInfo":{"partyIdType":"MSISDN","partyIdentifier":"+27710101999"}},
             "payee":{"partyIdInfo":{"partyIdType":"ACCOUNT_ID","partyIdentifier":"24450523"}},
             "amount":{"amount":"100.10","currency":"USD"}}""";
    /** Other values than in CHANNEL_REQUEST, to tell from which of the two a step reads. */
    static final String GSMA_REQUEST = """
            {"amount":"55.20","currency":"EUR","type":"transfer","debitParty":[{"key":"msisdn","value":"+27710202999"}],
             "creditParty":[{"key":"accountid","value":"30330303"}],"senderKyc":{"nationality":"ZA","gender":"f"},
             "requestingLei":"greenbank","receivingLei":"bluebank","internationalTransferInformation":{"receivingAmount":"1800.50",
             "receivingCurrency":"ZAR","currencyPair":"EUR/ZAR","currencyPairRate":"32.62"}}""";
    static final String REFUSAL = """
            {"errorCategory":"BusinessRule","errorCode":"InsufficientFunds","errorDescription":"Not enough money"}""";
    static final String SERVER_ERROR = "{\"status\":500,\"error\":\"Internal Server Error\"}";

    private static final ObjectMapper JSON = new ObjectMapper().configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true);
    /** Headers that don't count, and the two that have tests of their own. */
    private static final Set<String> NOT_RECORDED = Set.of("host", "user-agent", "accept", "accept-encoding", "connection",
            "content-length", "transfer-encoding", "x-correlationid", "x-callback-url", "identifier", "identifiertype", "correlation",
            "matched-stub-id");
    private static final HttpClient CLIENT = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    private static final AtomicInteger TESTS = new AtomicInteger();

    static {
        Stream.of(TOKENS, PROVIDER, CHANNEL).forEach(WireMockServer::start);
    }

    /** Each test has its own, so that one test's requests and messages aren't taken for another's. */
    final String transactionId = "tx-" + TESTS.incrementAndGet();
    /** The ID that the provider or channel gives this transaction. */
    final String serverId = "server-" + transactionId;

    @TestBean
    private ZeebeClient zeebeClient;

    @Autowired
    Environment environment;

    static ZeebeClient zeebeClient() {
        return ZEEBE.client();
    }

    @DynamicPropertySource
    static void hostsAndPort(DynamicPropertyRegistry registry) {
        int port = freePort();
        registry.add("camel.server-port", () -> port);
        registry.add("gsma.auth.host", () -> TOKENS.baseUrl() + "/token");
        registry.add("gsma.api.host", () -> PROVIDER.baseUrl() + "/mm");
        registry.add("gsma.api.channel", () -> "https://localhost:" + CHANNEL.httpsPort());
    }

    /**
     * A port that is free on all addresses, and not one that an outgoing connection may take before the start. Spring's
     * TestSocketUtils looks at localhost only, and the start of another connector has failed on a port it chose.
     */
    private static int freePort() {
        while (true) {
            int port = ThreadLocalRandom.current().nextInt(10_000, 30_000);
            try (ServerSocket socket = new ServerSocket(port)) {
                return socket.getLocalPort();
            } catch (IOException taken) {
                // try another one
            }
        }
    }

    @BeforeEach
    void forgetEarlierTests() {
        Stream.of(TOKENS, PROVIDER, CHANNEL).forEach(WireMockServer::resetAll);
        ZEEBE.clear();
        answerToken("token-1", 0);
    }

    static void answerToken(String token, int expiresIn) {
        answer(TOKENS, "/token", 200, "{\"accessToken\":\"" + token + "\",\"expiresIn\":" + expiresIn + "}");
    }

    static void answer(WireMockServer server, int status, String body) {
        answer(server, ".*", status, body);
    }

    static void answer(WireMockServer server, String url, int status, String body) {
        server.stubFor(any(urlMatching(url))
                .willReturn(aResponse().withStatus(status).withHeader("Content-Type", "application/json").withBody(body)));
    }

    /** The server takes the request, and the connection ends without an answer. */
    static void noAnswer(WireMockServer server, String url) {
        server.stubFor(any(urlMatching(url)).willReturn(aResponse().withFault(Fault.EMPTY_RESPONSE)));
    }

    /** Sends a request to the connector. */
    HttpResponse<String> send(String method, String path, String body, String... headers) {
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

    String state(String more) {
        return "{\"serverCorrelationId\":\"" + serverId + "\"," + more + "}";
    }

    /**
     * The variables of a job; null takes one away. serverCorrelationId is among them so that a step may start to set
     * it.
     */
    Map<String, Object> job(Object... more) {
        Map<String, Object> job = with(Map.of("transactionId", transactionId, "channelRequest", CHANNEL_REQUEST, "gsmaChannelRequest",
                GSMA_REQUEST, "isRtpRequest", false, "serverCorrelationId", serverId), more);
        job.values().removeIf(Objects::isNull);
        return job;
    }

    static Map<String, Object> with(Map<String, Object> variables, Object... more) {
        Map<String, Object> all = new HashMap<>(variables);
        for (int i = 0; i < more.length; i += 2) {
            all.put((String) more[i], more[i + 1]);
        }
        return all;
    }

    /** On its last try, so that a failure has the same outcome in a step that is tried again. */
    static Outcome run(String jobType, Map<String, Object> job) {
        return ZEEBE.run(jobType, job, 1, 1);
    }

    /** The workflow's variables after the step: the job's own, with those it completes with on top. */
    static Map<String, Object> completed(String jobType, Map<String, Object> job) {
        Outcome outcome = run(jobType, job);
        assertThat(outcome.completed()).as("completed; Zeebe was told %s", outcome).isNotNull();
        Map<String, Object> variables = new HashMap<>(job);
        variables.putAll(outcome.completed());
        return variables;
    }

    /** The same after the messages that the step sent have arrived too. */
    static Map<String, Object> after(String jobType, Map<String, Object> job) {
        int earlier = ZEEBE.messages().size();
        Map<String, Object> variables = completed(jobType, job);
        ZEEBE.messages().stream().skip(earlier).map(Message::variables).forEach(variables::putAll);
        return variables;
    }

    /** Name and correlation key of each message sent. */
    static List<String> messages() {
        return ZEEBE.messages().stream().map(message -> message.name() + " " + message.correlationKey()).toList();
    }

    /** What the provider and then channel received, each first to last. */
    static List<String> received() {
        return Stream.of(PROVIDER, CHANNEL).flatMap(server -> requests(server).stream()).map(GsmaRecording::describe).toList();
    }

    static List<LoggedRequest> requests(WireMockServer server) {
        return server.getAllServeEvents().reversed().stream().map(ServeEvent::getRequest).toList();
    }

    /** Method, decoded path, headers and body, in the form of {@link #toProvider}. */
    static String describe(LoggedRequest request) {
        String headers = request.getHeaders().all().stream().filter(header -> !NOT_RECORDED.contains(header.key().toLowerCase(Locale.ROOT)))
                .map(header -> "\n" + header.key().toLowerCase(Locale.ROOT) + ": " + String.join(", ", header.values())).sorted()
                .collect(Collectors.joining());
        return (request.getMethod() + " " + UriUtils.decode(request.getUrl(), StandardCharsets.UTF_8) + headers
                + sorted(request.getBodyAsString())).replaceAll("\\d{4}-\\d\\d-\\d\\dT\\d\\d:\\d\\d:\\d\\d(\\.\\d+)?Z", "<time>");
    }

    static String toProvider(String path) {
        return "GET /mm" + path + "\nauthorization: Bearer token-1\nx-date: <time>";
    }

    static String toProvider(String path, String body) {
        return "POST /mm" + path + "\nauthorization: Bearer token-1\ncontent-type: application/json\nx-date: <time>" + sorted(body);
    }

    /** On a new line; JSON with its keys sorted. */
    static String sorted(String body) {
        if (!body.startsWith("{") && !body.startsWith("[")) {
            return body.isEmpty() ? "" : "\n" + body;
        }
        try {
            return "\n" + JSON.writeValueAsString(JSON.readValue(body, Object.class));
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** How the connector's own object for this JSON prints itself. */
    static String printed(String json, Class<?> type) {
        try {
            return JSON.readValue(json, type).toString();
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException(e);
        }
    }
}
