package com.example.UrlMonitor.observability;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.MDC;
import org.springframework.core.Ordered;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.servlet.HandlerInterceptor;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

import java.io.IOException;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Populates safe, non-PII HTTP correlation fields in SLF4J {@link MDC} for structured logs:
 * {@code requestId}, {@code httpMethod}, URI-only {@code httpPath} (never query strings),
 * and authenticated UUID {@code userId} (via MVC {@link HandlerInterceptor} after JWT auth).
 *
 * <p>Has zero required constructor dependencies so {@code @WebMvcTest} slices stay self-contained.
 */
@Component
public class ObservabilityMdcFilter extends OncePerRequestFilter implements Ordered, WebMvcConfigurer {

    public static final String REQUEST_ID_HEADER = "X-Request-Id";
    public static final String MDC_REQUEST_ID = "requestId";
    public static final String MDC_HTTP_METHOD = "httpMethod";
    public static final String MDC_HTTP_PATH = "httpPath";
    public static final String MDC_USER_ID = "userId";

    private static final Pattern SAFE_REQUEST_ID_PATTERN = Pattern.compile("^[A-Za-z0-9._-]{1,64}$");

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE + 20;
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain) throws ServletException, IOException {
        String requestId = resolveSafeRequestId(request.getHeader(REQUEST_ID_HEADER));
        MDC.put(MDC_REQUEST_ID, requestId);
        if (request.getMethod() != null) {
            MDC.put(MDC_HTTP_METHOD, request.getMethod());
        }
        String requestUri = request.getRequestURI();
        if (requestUri != null) {
            MDC.put(MDC_HTTP_PATH, requestUri);
        }
        if (response.getHeader(REQUEST_ID_HEADER) == null) {
            response.setHeader(REQUEST_ID_HEADER, requestId);
        }

        try {
            filterChain.doFilter(request, response);
        } finally {
            MDC.remove(MDC_REQUEST_ID);
            MDC.remove(MDC_HTTP_METHOD);
            MDC.remove(MDC_HTTP_PATH);
            MDC.remove(MDC_USER_ID);
        }
    }

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(userIdMdcInterceptor());
    }

    HandlerInterceptor userIdMdcInterceptor() {
        return new UserIdMdcInterceptor();
    }

    static String resolveSafeRequestId(String rawHeader) {
        if (rawHeader != null && SAFE_REQUEST_ID_PATTERN.matcher(rawHeader).matches()) {
            return rawHeader;
        }
        return UUID.randomUUID().toString();
    }

    static final class UserIdMdcInterceptor implements HandlerInterceptor {

        @Override
        public boolean preHandle(
                HttpServletRequest request,
                HttpServletResponse response,
                Object handler) {
            Authentication authentication = SecurityContextHolder.getContext().getAuthentication();
            if (authentication != null && authentication.isAuthenticated()) {
                String principalName = authentication.getName();
                if (principalName != null) {
                    try {
                        UUID userId = UUID.fromString(principalName.trim());
                        MDC.put(MDC_USER_ID, userId.toString());
                    } catch (IllegalArgumentException ignored) {
                        // Omit non-UUID principals (e.g., anonymousUser or test stubs) cleanly.
                    }
                }
            }
            return true;
        }

        @Override
        public void afterCompletion(
                HttpServletRequest request,
                HttpServletResponse response,
                Object handler,
                Exception ex) {
            MDC.remove(MDC_USER_ID);
        }
    }
}
