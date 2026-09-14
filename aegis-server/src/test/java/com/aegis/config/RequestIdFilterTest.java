package com.aegis.config;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class RequestIdFilterTest {

    private final RequestIdFilter filter = new RequestIdFilter();

    @Test
    @DisplayName("Should generate UUID and populate MDC and response header when X-Request-ID is missing")
    void shouldGenerateRequestIdWhenHeaderAbsent() throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest();
        MockHttpServletResponse response = new MockHttpServletResponse();
        AtomicReference<String> mdcValueDuringFilter = new AtomicReference<>();

        MockFilterChain chain = new MockFilterChain() {
            @Override
            public void doFilter(jakarta.servlet.ServletRequest req, jakarta.servlet.ServletResponse res) {
                mdcValueDuringFilter.set(MDC.get(RequestIdFilter.MDC_KEY));
            }
        };

        filter.doFilter(request, response, chain);

        String responseHeader = response.getHeader(RequestIdFilter.REQUEST_ID_HEADER);
        assertThat(responseHeader).isNotNull();
        assertThat(responseHeader).matches("^[0-9a-fA-F-]{36}$");
        assertThat(mdcValueDuringFilter.get()).isEqualTo(responseHeader);
        // MDC must be cleared after filter completion to prevent thread pollution
        assertThat(MDC.get(RequestIdFilter.MDC_KEY)).isNull();
    }

    @Test
    @DisplayName("Should preserve existing X-Request-ID header value")
    void shouldPreserveExistingRequestId() throws Exception {
        String existingId = "client-trace-id-12345";
        MockHttpServletRequest request = new MockHttpServletRequest();
        request.addHeader(RequestIdFilter.REQUEST_ID_HEADER, existingId);
        MockHttpServletResponse response = new MockHttpServletResponse();
        AtomicReference<String> mdcValue = new AtomicReference<>();

        MockFilterChain chain = new MockFilterChain() {
            @Override
            public void doFilter(jakarta.servlet.ServletRequest req, jakarta.servlet.ServletResponse res) {
                mdcValue.set(MDC.get(RequestIdFilter.MDC_KEY));
            }
        };

        filter.doFilter(request, response, chain);

        assertThat(response.getHeader(RequestIdFilter.REQUEST_ID_HEADER)).isEqualTo(existingId);
        assertThat(mdcValue.get()).isEqualTo(existingId);
        assertThat(MDC.get(RequestIdFilter.MDC_KEY)).isNull();
    }

    @Test
    @DisplayName("Should fallback to X-Correlation-ID if X-Request-ID is absent")
    void shouldFallbackToCorrelationId() throws Exception {
        String correlationId = "corr-abc-987";
        MockHttpServletRequest request = new MockHttpServletRequest();
        request.addHeader(RequestIdFilter.CORRELATION_ID_HEADER, correlationId);
        MockHttpServletResponse response = new MockHttpServletResponse();
        AtomicReference<String> mdcValue = new AtomicReference<>();

        MockFilterChain chain = new MockFilterChain() {
            @Override
            public void doFilter(jakarta.servlet.ServletRequest req, jakarta.servlet.ServletResponse res) {
                mdcValue.set(MDC.get(RequestIdFilter.MDC_KEY));
            }
        };

        filter.doFilter(request, response, chain);

        assertThat(response.getHeader(RequestIdFilter.REQUEST_ID_HEADER)).isEqualTo(correlationId);
        assertThat(mdcValue.get()).isEqualTo(correlationId);
        assertThat(MDC.get(RequestIdFilter.MDC_KEY)).isNull();
    }
}
