package org.mifos.connector.gsma.account;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.UUID;
import org.mifos.connector.common.gsma.dto.AuthorizationCodeDTO;
import org.mifos.connector.common.worker.TryAgainException;
import org.mifos.connector.gsma.config.GsmaProperties;
import org.mifos.connector.gsma.provider.ProviderClient;
import org.mifos.connector.gsma.provider.ProviderClient.Answer;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

/** Has the provider make a code with which the owner of an account allows one payment. */
@Component
public class AuthorizationCodeService {

    private final ProviderClient provider;
    private final String account;
    private final ObjectMapper objectMapper;

    public AuthorizationCodeService(ProviderClient provider, GsmaProperties gsma, ObjectMapper objectMapper) {
        this.provider = provider;
        this.account = gsma.api().account();
        this.objectMapper = objectMapper;
    }

    /** callersId may be null. In a 201, json is the code alone. */
    public Answer create(String callersId, String identifierType, String identifier) throws JsonProcessingException {
        AuthorizationCodeDTO request = new AuthorizationCodeDTO();
        request.setRequestDate(Instant.now().toString());
        String correlationId = StringUtils.hasText(callersId) ? callersId : UUID.randomUUID().toString();
        Answer answer = provider.post(correlationId, null, request, account + "/{identifierType}/{identifier}/authorisationcodes",
                identifierType, identifier);
        if (answer.status() != 201) {
            return answer;
        }
        String code = objectMapper.readValue(answer.json(), AuthorizationCodeDTO.class).getAuthorisationCode();
        if (!StringUtils.hasText(code)) {
            throw new TryAgainException("The provider's answer to request " + correlationId + " has no authorization code");
        }
        return new Answer(answer.finished(), 201, code, answer.serverCorrelationId());
    }
}
