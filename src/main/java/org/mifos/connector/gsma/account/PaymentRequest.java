package org.mifos.connector.gsma.account;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Locale;
import java.util.Map;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.mifos.connector.common.mojaloop.dto.MoneyData;
import org.mifos.connector.common.mojaloop.dto.Party;
import org.mifos.connector.common.mojaloop.dto.PartyIdInfo;
import org.mifos.connector.common.worker.CannotRetryException;
import org.mifos.connector.common.worker.JobVariables;
import org.mifos.connector.gsma.zeebe.ZeebeVariables;
import org.springframework.util.StringUtils;

/** Reads what bills, links and mandates are made from. A request that lacks something is never sent. */
public final class PaymentRequest {

    private PaymentRequest() {}

    static TransactionChannelRequestDTO read(ObjectMapper json, Map<String, Object> variables) {
        return read(json, JobVariables.requiredText(variables, ZeebeVariables.CHANNEL_REQUEST), TransactionChannelRequestDTO.class);
    }

    @SuppressWarnings("checkstyle:AvoidHidingCauseException") // its text can quote the request
    public static <T> T read(ObjectMapper json, String request, Class<T> type) {
        try {
            T value = json.readValue(request, type);
            if (value != null) {
                return value;
            }
        } catch (JsonProcessingException unreadable) {
            // the same as nothing
        }
        throw new CannotRetryException("The request is not readable");
    }

    static MoneyData money(TransactionChannelRequestDTO request) {
        MoneyData money = request.getAmount();
        require(money != null && StringUtils.hasText(money.getAmount()), "amount");
        require(StringUtils.hasText(money.getCurrency()), "currency");
        return money;
    }

    static PartyIdInfo party(Party party, String name) {
        PartyIdInfo info = party == null ? null : party.getPartyIdInfo();
        require(info != null && StringUtils.hasText(info.getPartyIdentifier()), name);
        return info;
    }

    /** As the provider writes it, for example msisdn. */
    static String type(PartyIdInfo party) {
        require(party.getPartyIdType() != null, "partyIdType");
        return party.getPartyIdType().toString().toLowerCase(Locale.ROOT);
    }

    private static void require(boolean present, String name) {
        if (!present) {
            throw new CannotRetryException("The request has no " + name);
        }
    }
}
