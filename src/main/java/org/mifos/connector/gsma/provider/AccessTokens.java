package org.mifos.connector.gsma.provider;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.time.Instant;
import org.mifos.connector.common.gsma.dto.AccessTokenDTO;
import org.mifos.connector.common.worker.TryAgainException;
import org.mifos.connector.gsma.config.ConnectorCamelProperties;
import org.mifos.connector.gsma.config.GsmaProperties;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

/** The provider's access token, kept in memory until it expires. Each copy of the connector has its own. */
@Component
public class AccessTokens {

    private record Token(String value, Instant expires) {
    }

    private final RestClient http;
    private final GsmaProperties.Auth auth;
    private final ObjectMapper json;
    /** Null if there is none. */
    private volatile Token token;

    public AccessTokens(GsmaProperties gsma, ConnectorCamelProperties camel, ObjectMapper json) {
        this.http = ProviderClient.http(camel);
        this.auth = gsma.auth();
        this.json = json;
    }

    public String get() {
        Token current = token;
        if (current == null || !Instant.now().isBefore(current.expires())) {
            current = fetch();
            token = current;
        }
        return current.value();
    }

    /** The provider no longer takes the token, so the next call fetches a new one. */
    public void forget() {
        token = null;
    }

    @SuppressWarnings("checkstyle:AvoidHidingCauseException") // its text can quote the answer
    private Token fetch() {
        AccessTokenDTO answer;
        try {
            answer = http.post().uri(URI.create(auth.host()))
                    .headers(headers -> headers.setBasicAuth(auth.clientKey(), auth.clientSecret(), UTF_8))
                    .contentType(MediaType.APPLICATION_FORM_URLENCODED).body("grant_type=client_credentials".getBytes(UTF_8))
                    .exchange((request, response) -> {
                        if (response.getStatusCode().value() != 200) {
                            throw new TryAgainException("The provider gave no access token: HTTP " + response.getStatusCode().value());
                        }
                        return json.readValue(response.getBody(), AccessTokenDTO.class);
                    });
        } catch (ResourceAccessException noAnswer) {
            throw new TryAgainException("The provider gave no access token: " + noAnswer.getCause().getClass().getSimpleName());
        }
        if (answer == null || !StringUtils.hasText(answer.getaccessToken())) {
            throw new TryAgainException("The provider gave no access token: its answer has none");
        }
        return new Token(answer.getaccessToken(), Instant.now().plusSeconds(answer.getexpiresIn()));
    }
}
