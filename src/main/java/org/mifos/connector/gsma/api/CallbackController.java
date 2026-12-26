package org.mifos.connector.gsma.api;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.mifos.connector.gsma.api.ErrorAnswers.send;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.InputStream;
import java.util.function.BiPredicate;
import org.mifos.connector.common.gsma.dto.RequestStateDTO;
import org.mifos.connector.gsma.account.BillService;
import org.mifos.connector.gsma.account.LinkService;
import org.mifos.connector.gsma.account.PaymentRequest;
import org.springframework.util.Assert;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RestController;

/** Where the provider says what became of a request. */
@RestController
class CallbackController {

    private final BillService bills;
    private final LinkService links;
    private final ObjectMapper objectMapper;

    CallbackController(BillService bills, LinkService links, ObjectMapper objectMapper) {
        this.bills = bills;
        this.links = links;
        this.objectMapper = objectMapper;
    }

    @PutMapping("/bills/payment/callback/{id}")
    void billPaid(@PathVariable String id, InputStream body, HttpServletResponse response) throws IOException {
        receive(id, body, response, bills::paid);
    }

    @PutMapping("/links/callback/{id}")
    void linkCreated(@PathVariable String id, InputStream body, HttpServletResponse response) throws IOException {
        receive(id, body, response, links::created);
    }

    private void receive(String id, InputStream body, HttpServletResponse response, BiPredicate<String, RequestStateDTO> receiver)
            throws IOException {
        RequestStateDTO state = PaymentRequest.read(objectMapper, new String(body.readAllBytes(), UTF_8), RequestStateDTO.class);
        // our IDs have only these
        Assert.isTrue(id.matches("[\\w-]+"), "Not one of our IDs");
        // 503: the provider may call again
        send(response, receiver.test(id, state) ? 200 : 503, "application/json", null);
    }
}
