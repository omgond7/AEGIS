package com.aegis.config;

import com.aegis.dto.response.ErrorResponse;
import com.aegis.exception.PayloadTooLargeException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;

@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 1)
public class RequestSizeLimitFilter extends OncePerRequestFilter {

    private static final Logger log = LoggerFactory.getLogger(RequestSizeLimitFilter.class);
    public static final long MAX_REQUEST_SIZE = 1048576L; // 1MB

    private final ObjectMapper objectMapper;

    public RequestSizeLimitFilter(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain filterChain)
            throws ServletException, IOException {
        long contentLength = request.getContentLengthLong();
        if (contentLength > MAX_REQUEST_SIZE) {
            log.warn("Request rejected: Content-Length {} exceeds maximum allowed size of {} bytes", contentLength, MAX_REQUEST_SIZE);
            writePayloadTooLargeResponse(response);
            return;
        }

        HttpServletRequest wrappedRequest = new BoundedRequestWrapper(request, MAX_REQUEST_SIZE);
        try {
            filterChain.doFilter(wrappedRequest, response);
        } catch (Exception ex) {
            if (isPayloadTooLargeException(ex)) {
                if (!response.isCommitted()) {
                    log.warn("Request rejected: payload size limit exceeded during stream processing");
                    writePayloadTooLargeResponse(response);
                    return;
                }
            }
            throw ex;
        }
    }

    private boolean isPayloadTooLargeException(Throwable ex) {
        Throwable curr = ex;
        while (curr != null) {
            if (curr instanceof PayloadTooLargeException) {
                return true;
            }
            curr = curr.getCause();
        }
        return false;
    }

    private void writePayloadTooLargeResponse(HttpServletResponse response) throws IOException {
        response.setStatus(HttpStatus.PAYLOAD_TOO_LARGE.value());
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        ErrorResponse error = new ErrorResponse("PAYLOAD_TOO_LARGE", "Request payload exceeds maximum allowed size of 1MB", null);
        response.getWriter().write(objectMapper.writeValueAsString(error));
    }

    private static class BoundedRequestWrapper extends HttpServletRequestWrapper {
        private final long maxBytes;

        public BoundedRequestWrapper(HttpServletRequest request, long maxBytes) {
            super(request);
            this.maxBytes = maxBytes;
        }

        @Override
        public ServletInputStream getInputStream() throws IOException {
            ServletInputStream original = super.getInputStream();
            return new ServletInputStream() {
                private long bytesRead = 0;

                @Override
                public int read() throws IOException {
                    int b = original.read();
                    if (b != -1) {
                        bytesRead++;
                        checkLimit();
                    }
                    return b;
                }

                @Override
                public int read(byte[] b, int off, int len) throws IOException {
                    int n = original.read(b, off, len);
                    if (n > 0) {
                        bytesRead += n;
                        checkLimit();
                    }
                    return n;
                }

                private void checkLimit() throws IOException {
                    if (bytesRead > maxBytes) {
                        throw new PayloadTooLargeException("Request payload exceeds maximum allowed size of " + maxBytes + " bytes");
                    }
                }

                @Override
                public boolean isFinished() {
                    return original.isFinished();
                }

                @Override
                public boolean isReady() {
                    return original.isReady();
                }

                @Override
                public void setReadListener(ReadListener readListener) {
                    original.setReadListener(readListener);
                }
            };
        }
    }
}
