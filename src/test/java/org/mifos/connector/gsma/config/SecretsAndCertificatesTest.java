package org.mifos.connector.gsma.config;

import static com.github.tomakehurst.wiremock.client.WireMock.anyUrl;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.github.tomakehurst.wiremock.WireMockServer;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mifos.connector.GsmaConnectorApplication;
import org.mifos.connector.gsma.channel.ChannelClient;
import org.mifos.connector.gsma.provider.AccessTokens;
import org.mifos.connector.gsma.provider.ProviderClient;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

@ExtendWith(OutputCaptureExtension.class)
class SecretsAndCertificatesTest {

    /** A certificate that no list has, made out to localhost. */
    private static String keystore;
    private static WireMockServer server;

    @BeforeAll
    static void start(@TempDir Path folder) throws Exception {
        keystore = folder.resolve("own.p12").toString();
        new ProcessBuilder(System.getProperty("java.home") + "/bin/keytool", "-genkeypair", "-keyalg", "RSA", "-dname", "CN=own.test",
                "-ext", "SAN=dns:localhost", "-storepass", "changeit", "-keystore", keystore).start().waitFor();
        server = new WireMockServer(options().dynamicPort().dynamicHttpsPort().keystorePath(keystore).keystorePassword("changeit")
                .keyManagerPassword("changeit"));
        server.start();
        server.stubFor(post(urlEqualTo("/token")).willReturn(okJson("{\"accessToken\":\"token-1\",\"expiresIn\":3600}")));
        server.stubFor(get(anyUrl()).willReturn(okJson("{}")));
        server.stubFor(post(urlEqualTo("/channel/gsma/deposit")).willReturn(okJson("{\"serverCorrelationId\":\"server-1\"}")));
    }

    @AfterAll
    static void stop() {
        server.stop();
    }

    @ParameterizedTest
    @CsvSource({ "camel.host, camel, host", "gsma.auth.client-key, gsma, auth.clientKey",
            "gsma.auth.client-secret, gsma, auth.clientSecret" })
    void itDoesNotStartWithoutItsSecrets(String setting, String group, String field, CapturedOutput log) {
        Map<String, String> settings = new HashMap<>(Map.of("camel.host", "https://gsma.example", "gsma.auth.client-key", "made-up-key",
                "gsma.auth.client-secret", "made-up-secret"));
        settings.remove(setting);
        assertStartNames(settings, group, field);
        settings.put(setting, "");
        assertStartNames(settings, group, field);
        assertThat(log).doesNotContain("made-up-key", "made-up-secret");
    }

    private static void assertStartNames(Map<String, String> settings, String group, String field) {
        var application = new SpringApplicationBuilder(GsmaConnectorApplication.class);
        String[] arguments = Stream
                .concat(Stream.of("--server.port=0", "--management.server.port=0", "--zeebe.broker.contactpoint=127.0.0.1:1"),
                        settings.entrySet().stream().map(setting -> "--" + setting.getKey() + "=" + setting.getValue()))
                .toArray(String[]::new);
        assertThatThrownBy(() -> application.run(arguments).close()).hasStackTraceContaining("Binding validation errors on " + group)
                .hasStackTraceContaining("on field '" + field + "'");
    }

    @Test
    void theProvidersCertificateIsAlwaysChecked() {
        String https = "https://localhost:" + server.httpsPort();
        var json = new GsmaConnectorApplication().objectMapper();

        assertThatThrownBy(() -> new AccessTokens(gsma(https + "/token", https), json).get()).hasMessageContaining("SSL");

        GsmaProperties gsma = gsma("http://localhost:" + server.port() + "/token", https);
        var provider = new ProviderClient(gsma, new AccessTokens(gsma, json), json);
        assertThatThrownBy(() -> provider.get(String.class, "/accounts")).hasMessageContaining("SSL");

        var channel = new ChannelClient(gsma, new ConnectorProperties("https://gsma.example", true), json);
        assertThat(channel.deposit("greenbank", "tx-1", "{}").serverCorrelationId()).isEqualTo("server-1");
    }

    @Test
    void theProvidersCertificateCanComeFromJavasTrustStore() {
        System.setProperty("javax.net.ssl.trustStore", keystore);
        System.setProperty("javax.net.ssl.trustStorePassword", "changeit");
        try {
            var gsma = gsma("https://localhost:" + server.httpsPort() + "/token", "");
            assertThat(new AccessTokens(gsma, new GsmaConnectorApplication().objectMapper()).get()).isEqualTo("token-1");
            // the certificate names only localhost
            var otherName = gsma("https://127.0.0.1:" + server.httpsPort() + "/token", "");
            assertThatThrownBy(() -> new AccessTokens(otherName, new GsmaConnectorApplication().objectMapper()).get())
                    .hasMessageContaining("SSL");
        } finally {
            System.clearProperty("javax.net.ssl.trustStore");
            System.clearProperty("javax.net.ssl.trustStorePassword");
        }
    }

    @Test
    void anUncheckedChannelIsSaidAtStartup(CapturedOutput log) {
        var json = new GsmaConnectorApplication().objectMapper();
        GsmaProperties gsma = gsma("", "");
        new ChannelClient(gsma, new ConnectorProperties("https://gsma.example", false), json);
        assertThat(log).doesNotContain("camel.disable-ssl");

        new ChannelClient(gsma, new ConnectorProperties("https://gsma.example", true), json);
        assertThat(log.getAll().lines().filter(line -> line.contains("camel.disable-ssl"))).singleElement().asString().contains("WARN");
    }

    private static GsmaProperties gsma(String tokenAddress, String apiAndChannel) {
        return new GsmaProperties(new GsmaProperties.Api(apiAndChannel, "/accounts", apiAndChannel),
                new GsmaProperties.Auth(tokenAddress, "made-up-key", "made-up-secret"));
    }
}
