package org.mifos.connector.gsma.api;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.mifos.connector.gsma.api.ErrorAnswers.send;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.InputStream;
import java.util.Optional;
import java.util.UUID;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.mifos.connector.gsma.account.AuthorizationCodeService;
import org.mifos.connector.gsma.account.BillService;
import org.mifos.connector.gsma.account.LinkService;
import org.mifos.connector.gsma.account.MandateService;
import org.mifos.connector.gsma.account.PaymentRequest;
import org.mifos.connector.gsma.provider.ProviderClient.Answer;
import org.mifos.connector.gsma.transfer.ReversalService;
import org.springframework.util.StringUtils;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RestController;

/** The paths that ask the provider for something. A body is read as JSON whatever its Content-Type says. */
@RestController
class ProviderController {

    private static final String ID_HEADER = "X-CorrelationID";
    private static final String AUTHORIZATION_CODE = "/account/authcode/{identifierType}/{identifier}";
    private static final String BILLS = "/account/bills/{identifierType}/{identifier}";
    private static final String BILL_COMPANIES = "/account/billcompanies/{identifierType}/{identifier}";
    private static final String REVERSAL = "/transaction/reverse/{correlation}";
    private static final String JSON = "application/json";

    private final AuthorizationCodeService authorizationCodes;
    private final BillService bills;
    private final LinkService links;
    private final MandateService mandates;
    private final ReversalService reversals;
    private final ObjectMapper objectMapper;

    ProviderController(AuthorizationCodeService authorizationCodes, BillService bills, LinkService links, MandateService mandates,
            ReversalService reversals, ObjectMapper objectMapper) {
        this.authorizationCodes = authorizationCodes;
        this.bills = bills;
        this.links = links;
        this.mandates = mandates;
        this.reversals = reversals;
        this.objectMapper = objectMapper;
    }

    @GetMapping("/")
    void get(HttpServletResponse response) throws IOException {
        send(response, 200, "text/plain", "GET Good");
    }

    @PostMapping("/")
    void post(HttpServletResponse response) throws IOException {
        send(response, 200, "text/plain", "All Post Good");
    }

    /** Spring would run a GET for a HEAD, and a GET here can make a code or reverse a payment. */
    @RequestMapping(method = RequestMethod.HEAD, path = { "/", AUTHORIZATION_CODE, BILLS, BILL_COMPANIES, REVERSAL })
    void head() throws HttpRequestMethodNotSupportedException {
        throw new HttpRequestMethodNotSupportedException("HEAD");
    }

    @ErrorAnswers.PassesProviderError
    @GetMapping(AUTHORIZATION_CODE)
    void authorizationCode(@PathVariable String identifierType, @PathVariable String identifier,
            @RequestHeader(name = ID_HEADER, required = false) String correlationId, HttpServletResponse response) throws IOException {
        pass(response, authorizationCodes.create(correlationId, identifierType, identifier));
    }

    @ErrorAnswers.PassesProviderError
    @GetMapping(REVERSAL)
    void reverse(@PathVariable String correlation, @RequestHeader(name = ID_HEADER, required = false) String correlationId,
            HttpServletResponse response) throws IOException {
        pass(response, reversals.reverse(correlation, correlationId));
    }

    @GetMapping(BILLS)
    void bills(@PathVariable String identifierType, @PathVariable String identifier, HttpServletResponse response) throws IOException {
        send(response, 200, JSON, bills.bills(identifierType, identifier));
    }

    @GetMapping(BILL_COMPANIES)
    void billCompanies(@PathVariable String identifierType, @PathVariable String identifier, HttpServletResponse response)
            throws IOException {
        send(response, 200, JSON, bills.companies(identifierType, identifier));
    }

    @ErrorAnswers.PassesProviderError
    @PostMapping("/bills/payment")
    void payBill(@RequestHeader(name = ID_HEADER, required = false) String given, InputStream body, HttpServletResponse response)
            throws IOException {
        TransactionChannelRequestDTO request = read(body);
        pass(response, bills.pay(idFor(given, response), request));
    }

    @PostMapping("/links")
    void link(@RequestHeader(name = ID_HEADER, required = false) String given, InputStream body, HttpServletResponse response)
            throws IOException {
        TransactionChannelRequestDTO request = read(body);
        // the caller gets only the status
        send(response, links.create(idFor(given, response), request, false).status(), JSON, null);
    }

    @PostMapping("/account/debitmandate/{identifierType}/{identifier}")
    void mandate(@PathVariable String identifierType, @PathVariable String identifier,
            @RequestHeader(name = ID_HEADER, required = false) String given, InputStream body, HttpServletResponse response)
            throws IOException {
        TransactionChannelRequestDTO request = read(body);
        Optional<String> reference = mandates.create(idFor(given, response), identifierType, identifier, request,
                MandateService.DEFAULT_PAYMENTS);
        send(response, reference.isPresent() ? 201 : 202, JSON, reference.orElse(null));
    }

    private TransactionChannelRequestDTO read(InputStream body) throws IOException {
        return PaymentRequest.read(objectMapper, new String(body.readAllBytes(), UTF_8), TransactionChannelRequestDTO.class);
    }

    /** The caller's X-CorrelationID, or a new one. The answer names it: a repeat with it is safe. */
    private static String idFor(String given, HttpServletResponse response) {
        String correlationId = StringUtils.hasText(given) ? given : UUID.randomUUID().toString();
        response.setHeader(ID_HEADER, correlationId);
        return correlationId;
    }

    private static void pass(HttpServletResponse response, Answer answer) throws IOException {
        send(response, answer.status(), JSON, answer.json());
    }
}
