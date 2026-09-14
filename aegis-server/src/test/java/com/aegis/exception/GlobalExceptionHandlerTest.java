package com.aegis.exception;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.nullValue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = GlobalExceptionHandlerTest.TestErrorController.class)
@Import({GlobalExceptionHandler.class, GlobalExceptionHandlerTest.TestErrorController.class})
class GlobalExceptionHandlerTest {

    @Autowired
    private MockMvc mockMvc;

    record SampleRequest(@NotBlank(message = "name cannot be blank") String name) {}

    @RestController
    static class TestErrorController {
        @GetMapping("/test/not-found")
        void throwNotFound() {
            throw new NotFoundException("Workflow not found: 123");
        }

        @GetMapping("/test/conflict")
        void throwConflict() {
            throw new ConflictException("WORKFLOW_ALREADY_RUNNING", "Workflow is already active");
        }

        @GetMapping("/test/lease-expired")
        void throwLeaseExpired() {
            throw new LeaseExpiredException("Task lease has expired");
        }

        @GetMapping("/test/validation")
        void throwValidation() {
            throw new ValidationException("Invalid workflow parameters", List.of("priority must be >= 0", "name required"));
        }

        @PostMapping("/test/bean-validation")
        void throwBeanValidation(@Valid @RequestBody SampleRequest request) {}

        @GetMapping("/test/unhandled")
        void throwUnhandled() {
            throw new RuntimeException("Database connection unexpectedly dropped!");
        }
    }

    @Test
    @DisplayName("NotFoundException should return 404 with NOT_FOUND code")
    void shouldHandleNotFoundException() throws Exception {
        mockMvc.perform(get("/test/not-found"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("NOT_FOUND"))
                .andExpect(jsonPath("$.message").value("Workflow not found: 123"))
                .andExpect(jsonPath("$.details").value(nullValue()));
    }

    @Test
    @DisplayName("ConflictException should return 409 with specified code")
    void shouldHandleConflictException() throws Exception {
        mockMvc.perform(get("/test/conflict"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("WORKFLOW_ALREADY_RUNNING"))
                .andExpect(jsonPath("$.message").value("Workflow is already active"))
                .andExpect(jsonPath("$.details").value(nullValue()));
    }

    @Test
    @DisplayName("LeaseExpiredException should return 409 with LEASE_EXPIRED code")
    void shouldHandleLeaseExpiredException() throws Exception {
        mockMvc.perform(get("/test/lease-expired"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("LEASE_EXPIRED"))
                .andExpect(jsonPath("$.message").value("Task lease has expired"))
                .andExpect(jsonPath("$.details").value(nullValue()));
    }

    @Test
    @DisplayName("ValidationException should return 400 with VALIDATION_ERROR code and details list")
    void shouldHandleValidationException() throws Exception {
        mockMvc.perform(get("/test/validation"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.message").value("Invalid workflow parameters"))
                .andExpect(jsonPath("$.details", contains("priority must be >= 0", "name required")));
    }

    @Test
    @DisplayName("MethodArgumentNotValidException should return 400 with field errors")
    void shouldHandleMethodArgumentNotValidException() throws Exception {
        mockMvc.perform(post("/test/bean-validation")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.message").value("Request validation failed"))
                .andExpect(jsonPath("$.details", contains("name: name cannot be blank")));
    }

    @Test
    @DisplayName("Malformed JSON should return 400 with MALFORMED_REQUEST code")
    void shouldHandleMalformedJson() throws Exception {
        mockMvc.perform(post("/test/bean-validation")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{invalid json"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("MALFORMED_REQUEST"))
                .andExpect(jsonPath("$.message").value("Malformed or unreadable JSON request body"));
    }

    @Test
    @DisplayName("Unhandled Exception should return 500 with INTERNAL_ERROR and generic message without stack trace")
    void shouldHandleUnhandledException() throws Exception {
        mockMvc.perform(get("/test/unhandled"))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.code").value("INTERNAL_ERROR"))
                .andExpect(jsonPath("$.message").value("An internal error occurred"))
                .andExpect(jsonPath("$.details").value(nullValue()));
    }

    @Test
    @DisplayName("Unknown route should return 404 with NOT_FOUND code")
    void shouldHandleNoResourceFoundException() throws Exception {
        mockMvc.perform(get("/api/v1/unknown-endpoint-route"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("NOT_FOUND"))
                .andExpect(jsonPath("$.message").isNotEmpty())
                .andExpect(jsonPath("$.details").value(nullValue()));
    }
}
