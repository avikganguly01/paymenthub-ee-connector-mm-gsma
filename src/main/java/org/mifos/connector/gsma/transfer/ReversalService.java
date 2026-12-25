package org.mifos.connector.gsma.transfer;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.util.UUID;
import org.mifos.connector.common.gsma.dto.GSMATransaction;
import org.mifos.connector.common.worker.TryAgainException;
import org.mifos.connector.gsma.provider.ProviderClient;
import org.mifos.connector.gsma.provider.ProviderClient.Answer;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

/** Has the provider take a payment back. */
@Component
public class ReversalService {

    private final ProviderClient provider;

    public ReversalService(ProviderClient provider) {
        this.provider = provider;
    }

    /** correlation: the X-CorrelationID the payment was sent with. callersId, for the reversal itself, may be null. */
    public Answer reverse(String correlation, String callersId) {
        String reference = provider.result(GSMATransaction.class, correlation).getTransactionReference();
        if (!StringUtils.hasText(reference)) {
            throw new TryAgainException("The provider's transaction for " + correlation + " has no reference");
        }
        GSMATransaction reversal = new GSMATransaction();
        reversal.setType("reversal");
        // the payment's own ID can't be used again: the provider would answer with the payment
        boolean usable = StringUtils.hasText(callersId) && !callersId.equals(correlation);
        // always the same for one payment, so that asking twice reverses it once
        String correlationId = usable ? callersId : UUID.nameUUIDFromBytes(correlation.getBytes(UTF_8)).toString();
        return provider.post(correlationId, null, reversal, "/transactions/{reference}/reversals", reference);
    }
}
