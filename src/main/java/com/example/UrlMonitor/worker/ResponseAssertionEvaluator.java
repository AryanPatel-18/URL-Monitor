package com.example.UrlMonitor.worker;

import com.example.UrlMonitor.monitor.MonitorExecutionTarget;
import com.example.UrlMonitor.monitor.RequestConfig;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Evaluates HTTP status, response time, headers, body text, and bounded JSONPath assertions (W-7, W-8).
 */
@Component
public class ResponseAssertionEvaluator {

    public static final String ERROR_RESPONSE_TIME_EXCEEDED = "RESPONSE_TIME_EXCEEDED";
    public static final String ERROR_STATUS_MISMATCH = "STATUS_MISMATCH";
    public static final String ERROR_ASSERTION_FAILED = "ASSERTION_FAILED";

    public record AssertionResult(
            boolean success,
            String errorType,
            String errorMessage
    ) {
        public static AssertionResult ok() {
            return new AssertionResult(true, null, null);
        }

        public static AssertionResult fail(String errorType, String errorMessage) {
            return new AssertionResult(false, errorType, errorMessage);
        }
    }

    private final ObjectMapper objectMapper;

    public ResponseAssertionEvaluator() {
        this(new ObjectMapper());
    }

    @Autowired
    public ResponseAssertionEvaluator(ObjectMapper objectMapper) {
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
    }

    /**
     * Buffers response body only when body-level assertions are configured (W-7).
     */
    public boolean needsResponseBody(MonitorExecutionTarget target) {
        if (target == null || target.requestConfig() == null || target.requestConfig().assertions() == null) {
            return false;
        }
        RequestConfig.AssertionsConfig assertions = target.requestConfig().assertions();
        return !assertions.bodyContains().isEmpty() || !assertions.jsonPath().isEmpty();
    }

    /**
     * Bounded {@link HttpResponse.BodyHandler} enforcing {@code maxBytes} via Content-Length precheck
     * and streaming byte counting. Cancels the upstream subscription immediately on overflow.
     */
    public static HttpResponse.BodyHandler<byte[]> boundedBodyHandler(int maxBytes) {
        if (maxBytes < 1) {
            throw new IllegalArgumentException("maxBytes must be >= 1");
        }
        return responseInfo -> {
            OptionalLong contentLength = responseInfo.headers().firstValueAsLong("Content-Length");
            if (contentLength.isPresent() && contentLength.getAsLong() > maxBytes) {
                return new FailingBoundedSubscriber(
                        new ResponseTooLargeException(
                                "Response Content-Length " + contentLength.getAsLong()
                                        + " exceeds limit of " + maxBytes + " bytes"));
            }
            return new BoundedByteArraySubscriber(maxBytes);
        };
    }

    public AssertionResult evaluate(
            int statusCode,
            long responseTimeMs,
            Map<String, List<String>> headers,
            byte[] body,
            int expectedStatusCode,
            Integer expectedResponseTimeMs,
            RequestConfig.AssertionsConfig assertions) {

        if (expectedResponseTimeMs != null && responseTimeMs > expectedResponseTimeMs) {
            return AssertionResult.fail(
                    ERROR_RESPONSE_TIME_EXCEEDED,
                    "Response time " + responseTimeMs + " ms exceeded expected " + expectedResponseTimeMs + " ms"
            );
        }

        if (assertions != null && !assertions.acceptedStatusCodes().isEmpty()) {
            if (!assertions.acceptedStatusCodes().contains(statusCode)) {
                return AssertionResult.fail(
                        ERROR_STATUS_MISMATCH,
                        "HTTP status " + statusCode + " not in acceptedStatusCodes " + assertions.acceptedStatusCodes()
                );
            }
        } else if (statusCode != expectedStatusCode) {
            return AssertionResult.fail(
                    ERROR_STATUS_MISMATCH,
                    "HTTP status " + statusCode + " did not match expected " + expectedStatusCode
            );
        }

        if (assertions == null) {
            return AssertionResult.ok();
        }

        if (!assertions.headerEquals().isEmpty()) {
            AssertionResult headerCheck = evaluateHeaderEquals(headers, assertions.headerEquals());
            if (!headerCheck.success()) {
                return headerCheck;
            }
        }

        if (!assertions.bodyContains().isEmpty()) {
            String bodyText = body == null ? "" : new String(body, StandardCharsets.UTF_8);
            for (String expectedSubstring : assertions.bodyContains()) {
                if (expectedSubstring != null && !bodyText.contains(expectedSubstring)) {
                    return AssertionResult.fail(
                            ERROR_ASSERTION_FAILED,
                            "Response body did not contain expected substring"
                    );
                }
            }
        }

        if (!assertions.jsonPath().isEmpty()) {
            AssertionResult jsonCheck = evaluateJsonPathAssertions(body, assertions.jsonPath());
            if (!jsonCheck.success()) {
                return jsonCheck;
            }
        }

        return AssertionResult.ok();
    }

    private AssertionResult evaluateHeaderEquals(
            Map<String, List<String>> headers,
            Map<String, String> expectedHeaders) {
        Map<String, List<String>> actualHeaders = headers == null ? Map.of() : headers;
        for (Map.Entry<String, String> expected : expectedHeaders.entrySet()) {
            String headerName = expected.getKey();
            String expectedValue = expected.getValue();
            boolean matched = false;
            for (Map.Entry<String, List<String>> actual : actualHeaders.entrySet()) {
                if (actual.getKey() != null && actual.getKey().equalsIgnoreCase(headerName)) {
                    List<String> values = actual.getValue();
                    if (values != null && values.stream().anyMatch(v -> Objects.equals(v, expectedValue))) {
                        matched = true;
                        break;
                    }
                }
            }
            if (!matched) {
                return AssertionResult.fail(
                        ERROR_ASSERTION_FAILED,
                        "Response header '" + headerName + "' did not match expected value"
                );
            }
        }
        return AssertionResult.ok();
    }

    private AssertionResult evaluateJsonPathAssertions(
            byte[] body,
            List<RequestConfig.JsonPathAssertion> jsonPathAssertions) {
        if (body == null || body.length == 0) {
            return AssertionResult.fail(
                    ERROR_ASSERTION_FAILED,
                    "Response body is empty; cannot evaluate jsonPath assertions"
            );
        }
        final JsonNode root;
        try {
            root = objectMapper.readTree(body);
        } catch (Exception ex) {
            return AssertionResult.fail(
                    ERROR_ASSERTION_FAILED,
                    "Response body is not valid JSON for jsonPath assertions"
            );
        }

        for (RequestConfig.JsonPathAssertion assertion : jsonPathAssertions) {
            if (assertion == null || assertion.path() == null || assertion.op() == null) {
                return AssertionResult.fail(ERROR_ASSERTION_FAILED, "Invalid jsonPath assertion configuration");
            }
            try {
                NodeLookup lookup = resolveJsonPath(root, assertion.path());
                if (!evaluateOperator(lookup, assertion.op(), assertion.expected())) {
                    return AssertionResult.fail(
                            ERROR_ASSERTION_FAILED,
                            "jsonPath assertion failed for path '" + assertion.path() + "' with op " + assertion.op()
                    );
                }
            } catch (RuntimeException ex) {
                return AssertionResult.fail(
                        ERROR_ASSERTION_FAILED,
                        "jsonPath assertion evaluation failed for path '" + assertion.path() + "' with op " + assertion.op()
                );
            }
        }
        return AssertionResult.ok();
    }

    private record NodeLookup(boolean found, JsonNode node) {
        static NodeLookup missing() {
            return new NodeLookup(false, null);
        }

        static NodeLookup of(JsonNode node) {
            return new NodeLookup(true, node);
        }
    }

    private static NodeLookup resolveJsonPath(JsonNode root, String path) {
        if (root == null || path == null || !path.startsWith("$")) {
            return NodeLookup.missing();
        }
        if ("$".equals(path)) {
            return NodeLookup.of(root);
        }
        JsonNode current = root;
        int idx = 1;
        int len = path.length();
        while (idx < len) {
            char ch = path.charAt(idx);
            if (ch == '.') {
                idx++;
                int start = idx;
                while (idx < len && path.charAt(idx) != '.' && path.charAt(idx) != '[') {
                    idx++;
                }
                if (start == idx) {
                    return NodeLookup.missing();
                }
                String field = path.substring(start, idx);
                if (current == null || !current.isObject() || !current.has(field)) {
                    return NodeLookup.missing();
                }
                current = current.get(field);
            } else if (ch == '[') {
                int closeIdx = path.indexOf(']', idx + 1);
                if (closeIdx <= idx + 1) {
                    return NodeLookup.missing();
                }
                int arrayIndex;
                try {
                    arrayIndex = Integer.parseInt(path.substring(idx + 1, closeIdx));
                } catch (NumberFormatException ex) {
                    return NodeLookup.missing();
                }
                if (arrayIndex < 0 || current == null || !current.isArray() || arrayIndex >= current.size()) {
                    return NodeLookup.missing();
                }
                current = current.get(arrayIndex);
                idx = closeIdx + 1;
            } else {
                return NodeLookup.missing();
            }
        }
        return NodeLookup.of(current);
    }

    private static boolean evaluateOperator(NodeLookup lookup, RequestConfig.JsonPathOperator op, Object expected) {
        boolean existsNonNull = lookup.found() && lookup.node() != null && !lookup.node().isMissingNode() && !lookup.node().isNull();
        return switch (op) {
            case EXISTS -> existsNonNull;
            case NOT_EXISTS -> !existsNonNull;
            case EQUALS -> lookup.found() && lookup.node() != null && !lookup.node().isMissingNode()
                    && valuesEqual(lookup.node(), expected);
            case NOT_EQUALS -> lookup.found() && lookup.node() != null && !lookup.node().isMissingNode()
                    && !valuesEqual(lookup.node(), expected);
            case CONTAINS -> lookup.found() && evaluateContains(lookup.node(), expected);
            case GT -> compareNumeric(lookup, expected) > 0 && isNumericComparisonValid(lookup, expected);
            case GTE -> compareNumeric(lookup, expected) >= 0 && isNumericComparisonValid(lookup, expected);
            case LT -> compareNumeric(lookup, expected) < 0 && isNumericComparisonValid(lookup, expected);
            case LTE -> compareNumeric(lookup, expected) <= 0 && isNumericComparisonValid(lookup, expected);
            case IN -> lookup.found() && lookup.node() != null && !lookup.node().isMissingNode()
                    && evaluateIn(lookup.node(), expected);
        };
    }

    private static boolean evaluateContains(JsonNode node, Object expected) {
        if (node == null || node.isMissingNode() || node.isNull() || expected == null) {
            return false;
        }
        if (node.isString()) {
            String expectedText = String.valueOf(expected);
            return node.asStringOpt().map(actual -> actual.contains(expectedText)).orElse(false);
        }
        if (node.isArray()) {
            for (JsonNode item : node) {
                if (valuesEqual(item, expected)) {
                    return true;
                }
            }
            return false;
        }
        return false;
    }

    private static boolean evaluateIn(JsonNode node, Object expected) {
        if (expected instanceof Collection<?> collection) {
            for (Object candidate : collection) {
                if (valuesEqual(node, candidate)) {
                    return true;
                }
            }
            return false;
        }
        if (expected instanceof Object[] array) {
            for (Object candidate : array) {
                if (valuesEqual(node, candidate)) {
                    return true;
                }
            }
            return false;
        }
        return valuesEqual(node, expected);
    }

    private static boolean isNumericComparisonValid(NodeLookup lookup, Object expected) {
        return lookup.found()
                && lookup.node() != null
                && lookup.node().isNumber()
                && toBigDecimal(expected) != null;
    }

    private static int compareNumeric(NodeLookup lookup, Object expected) {
        if (!lookup.found() || lookup.node() == null || !lookup.node().isNumber()) {
            return 0;
        }
        BigDecimal expectedDecimal = toBigDecimal(expected);
        if (expectedDecimal == null) {
            return 0;
        }
        return lookup.node().decimalValue().compareTo(expectedDecimal);
    }

    private static BigDecimal toBigDecimal(Object value) {
        if (value instanceof BigDecimal bd) {
            return bd;
        }
        if (value instanceof Integer || value instanceof Long || value instanceof Short || value instanceof Byte) {
            return BigDecimal.valueOf(((Number) value).longValue());
        }
        if (value instanceof Number n) {
            double d = n.doubleValue();
            if (Double.isNaN(d) || Double.isInfinite(d)) {
                return null;
            }
            return BigDecimal.valueOf(d);
        }
        if (value instanceof String s && !s.isBlank()) {
            try {
                return new BigDecimal(s.trim());
            } catch (NumberFormatException ex) {
                return null;
            }
        }
        return null;
    }

    private static boolean valuesEqual(JsonNode node, Object expected) {
        if (node == null) {
            return false;
        }
        if (expected == null) {
            return node.isNull();
        }
        if (node.isNull() || node.isContainer() || node.isMissingNode()) {
            return false;
        }
        if (node.isNumber()) {
            BigDecimal expectedDecimal = toBigDecimal(expected);
            return expectedDecimal != null && node.decimalValue().compareTo(expectedDecimal) == 0;
        }
        if (node.isBoolean()) {
            if (expected instanceof Boolean b) {
                return node.booleanValue() == b;
            }
            if (expected instanceof String s) {
                return ("true".equalsIgnoreCase(s) && node.booleanValue())
                        || ("false".equalsIgnoreCase(s) && !node.booleanValue());
            }
            return false;
        }
        if (node.isString()) {
            return node.asStringOpt()
                    .map(actual -> Objects.equals(actual, String.valueOf(expected)))
                    .orElse(false);
        }
        return node.asStringOpt()
                .map(actual -> Objects.equals(actual, String.valueOf(expected)))
                .orElse(false);
    }

    private static final class FailingBoundedSubscriber implements HttpResponse.BodySubscriber<byte[]> {
        private final ResponseTooLargeException error;
        private final CompletableFuture<byte[]> future = new CompletableFuture<>();

        private FailingBoundedSubscriber(ResponseTooLargeException error) {
            this.error = error;
            this.future.completeExceptionally(error);
        }

        @Override
        public CompletionStage<byte[]> getBody() {
            return future;
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            if (subscription != null) {
                subscription.cancel();
            }
            future.completeExceptionally(error);
        }

        @Override
        public void onNext(List<ByteBuffer> item) {
            // Cancelled on subscribe
        }

        @Override
        public void onError(Throwable throwable) {
            future.completeExceptionally(error);
        }

        @Override
        public void onComplete() {
            future.completeExceptionally(error);
        }
    }

    private static final class BoundedByteArraySubscriber implements HttpResponse.BodySubscriber<byte[]> {
        private final int maxBytes;
        private final CompletableFuture<byte[]> future = new CompletableFuture<>();
        private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        private final AtomicBoolean done = new AtomicBoolean(false);
        private Flow.Subscription subscription;
        private long totalRead = 0L;

        private BoundedByteArraySubscriber(int maxBytes) {
            this.maxBytes = maxBytes;
        }

        @Override
        public CompletionStage<byte[]> getBody() {
            return future;
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
            subscription.request(Long.MAX_VALUE);
        }

        @Override
        public void onNext(List<ByteBuffer> items) {
            if (done.get() || items == null) {
                return;
            }
            for (ByteBuffer buf : items) {
                int remaining = buf.remaining();
                if (remaining == 0) {
                    continue;
                }
                if (totalRead + remaining > maxBytes) {
                    if (done.compareAndSet(false, true)) {
                        if (subscription != null) {
                            subscription.cancel();
                        }
                        future.completeExceptionally(new ResponseTooLargeException(
                                "Response body exceeded limit of " + maxBytes + " bytes"));
                    }
                    return;
                }
                byte[] chunk = new byte[remaining];
                buf.get(chunk);
                buffer.write(chunk, 0, chunk.length);
                totalRead += remaining;
            }
        }

        @Override
        public void onError(Throwable throwable) {
            if (done.compareAndSet(false, true)) {
                future.completeExceptionally(throwable);
            }
        }

        @Override
        public void onComplete() {
            if (done.compareAndSet(false, true)) {
                future.complete(buffer.toByteArray());
            }
        }
    }
}
