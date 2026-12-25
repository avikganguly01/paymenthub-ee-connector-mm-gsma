package org.mifos.connector.gsma.api;

import static java.nio.charset.StandardCharsets.UTF_8;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import org.mifos.connector.common.worker.CannotRetryException;
import org.mifos.connector.common.worker.TryAgainException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.client.RestClientResponseException;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.HandlerMapping;
import org.springframework.web.servlet.NoHandlerFoundException;

/** How every path answers, also when it fails. */
@RestControllerAdvice
class ErrorAnswers {

    private static final Logger logger = LoggerFactory.getLogger(ErrorAnswers.class);

    /** On a path whose caller also gets the body of the provider's error, not only its status. */
    @Retention(RetentionPolicy.RUNTIME)
    @interface PassesProviderError {}

    static void send(HttpServletResponse response, int status, String contentType, String body) throws IOException {
        response.setStatus(status);
        if (contentType != null) {
            response.setHeader(HttpHeaders.CONTENT_TYPE, contentType);
        }
        if (body != null) {
            response.getOutputStream().write(body.getBytes(UTF_8));
        }
    }

    /** A callback that fails is always a 500, so that the provider sends it again. */
    @ExceptionHandler(Exception.class)
    void failed(Exception failure, HandlerMethod handler, HttpServletRequest request, HttpServletResponse response) throws IOException {
        // the pattern, because an address can name a customer
        String path = request.getMethod() + " " + request.getAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE);
        int status = 500;
        String contentType = "application/json";
        String body = null;
        if (failure.getCause() instanceof RestClientResponseException error) {
            logger.warn("{} failed: the provider answered HTTP {}", path, error.getStatusCode().value());
            if (handler.getBeanType() != CallbackController.class) {
                status = error.getStatusCode().value();
                if (handler.hasMethodAnnotation(PassesProviderError.class)) {
                    contentType = error.getResponseHeaders().getFirst(HttpHeaders.CONTENT_TYPE);
                    body = error.getResponseBodyAsString();
                }
            }
        } else {
            // only the texts we write ourselves, on one line
            boolean ours = failure instanceof TryAgainException || failure instanceof CannotRetryException;
            logger.warn("{} failed: {}", path, ours ? failure.getMessage().replaceAll("\\v", " ") : failure.getClass().getSimpleName());
        }
        send(response, status, contentType, body);
    }

    @ExceptionHandler(NoHandlerFoundException.class)
    void noSuchPath(HttpServletResponse response) throws IOException {
        send(response, 404, "text/plain", "No matching path found");
    }

    @ExceptionHandler(HttpRequestMethodNotSupportedException.class)
    void wrongMethod(HttpServletResponse response) throws IOException {
        send(response, 405, "text/plain", "Method not allowed");
    }
}
