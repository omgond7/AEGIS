package com.aegis.exception;

import com.aegis.dto.response.ErrorResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.MessageSourceResolvable;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.FieldError;
import org.springframework.validation.ObjectError;
import org.springframework.web.HttpMediaTypeNotSupportedException;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.HandlerMethodValidationException;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.multipart.MaxUploadSizeExceededException;
import org.springframework.web.servlet.resource.NoResourceFoundException;

import jakarta.validation.ConstraintViolationException;
import java.util.List;

@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(NotFoundException.class)
    public ResponseEntity<ErrorResponse> handleNotFound(NotFoundException e) {
        log.warn("Resource not found: {}", e.getMessage());
        return ResponseEntity.status(404)
                .body(new ErrorResponse("NOT_FOUND", e.getMessage(), null));
    }

    @ExceptionHandler(ConflictException.class)
    public ResponseEntity<ErrorResponse> handleConflict(ConflictException e) {
        log.warn("Conflict exception (code: {}): {}", e.getCode(), e.getMessage());
        return ResponseEntity.status(409)
                .body(new ErrorResponse(e.getCode(), e.getMessage(), null));
    }

    @ExceptionHandler(IllegalStateException.class)
    public ResponseEntity<ErrorResponse> handleIllegalState(IllegalStateException e) {
        log.warn("Illegal state exception: {}", e.getMessage());
        return ResponseEntity.status(409)
                .body(new ErrorResponse("INVALID_STATE_TRANSITION", e.getMessage(), null));
    }

    @ExceptionHandler(ValidationException.class)
    public ResponseEntity<ErrorResponse> handleValidation(ValidationException e) {
        log.warn("Validation exception: {}", e.getMessage());
        return ResponseEntity.status(400)
                .body(new ErrorResponse("VALIDATION_ERROR", e.getMessage(), e.getErrors()));
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ErrorResponse> handleMethodArgNotValid(MethodArgumentNotValidException e) {
        List<String> errors = e.getBindingResult().getAllErrors().stream()
                .map(error -> {
                    if (error instanceof FieldError fieldError) {
                        return fieldError.getField() + ": " + fieldError.getDefaultMessage();
                    }
                    return error.getDefaultMessage();
                })
                .sorted()
                .toList();
        log.warn("Method argument validation failed: {}", errors);

        List<String> globalMessages = e.getBindingResult().getGlobalErrors().stream()
                .map(ObjectError::getDefaultMessage)
                .toList();

        String message = "Request validation failed";
        if (globalMessages.contains("Task names must be unique within workflow")) {
            message = "Task names must be unique within workflow";
        } else if (globalMessages.contains("Invalid task dependency")) {
            message = "Invalid task dependency";
        } else if (!globalMessages.isEmpty()) {
            message = globalMessages.get(0);
        }

        return ResponseEntity.status(400)
                .body(new ErrorResponse("VALIDATION_ERROR", message, errors));
    }

    @ExceptionHandler(ConstraintViolationException.class)
    public ResponseEntity<ErrorResponse> handleConstraintViolation(ConstraintViolationException e) {
        List<String> errors = e.getConstraintViolations().stream()
                .map(cv -> cv.getPropertyPath() + ": " + cv.getMessage())
                .sorted()
                .toList();
        log.warn("Constraint violation: {}", errors);
        return ResponseEntity.status(400)
                .body(new ErrorResponse("VALIDATION_ERROR", "Request validation failed", errors));
    }

    @ExceptionHandler(HandlerMethodValidationException.class)
    public ResponseEntity<ErrorResponse> handleHandlerMethodValidation(HandlerMethodValidationException e) {
        List<String> errors = e.getAllErrors().stream()
                .map(MessageSourceResolvable::getDefaultMessage)
                .sorted()
                .toList();
        log.warn("Handler method validation failed: {}", errors);
        return ResponseEntity.status(400)
                .body(new ErrorResponse("VALIDATION_ERROR", "Request validation failed", errors));
    }

    @ExceptionHandler(MethodArgumentTypeMismatchException.class)
    public ResponseEntity<ErrorResponse> handleTypeMismatch(MethodArgumentTypeMismatchException e) {
        String param = e.getName();
        String value = e.getValue() != null ? e.getValue().toString() : "null";
        String message = String.format("Invalid value '%s' for parameter '%s'", value, param);
        log.warn("Method argument type mismatch: {}", message);
        return ResponseEntity.status(400)
                .body(new ErrorResponse("INVALID_ARGUMENT", message, null));
    }

    @ExceptionHandler(MissingServletRequestParameterException.class)
    public ResponseEntity<ErrorResponse> handleMissingParam(MissingServletRequestParameterException e) {
        log.warn("Missing request parameter: {}", e.getParameterName());
        return ResponseEntity.status(400)
                .body(new ErrorResponse("MISSING_PARAMETER", "Required parameter '" + e.getParameterName() + "' is missing", null));
    }

    @ExceptionHandler(PayloadTooLargeException.class)
    public ResponseEntity<ErrorResponse> handlePayloadTooLarge(PayloadTooLargeException e) {
        log.warn("Payload too large: {}", e.getMessage());
        return ResponseEntity.status(413)
                .body(new ErrorResponse("PAYLOAD_TOO_LARGE", "Request payload exceeds maximum allowed size of 1MB", null));
    }

    @ExceptionHandler(MaxUploadSizeExceededException.class)
    public ResponseEntity<ErrorResponse> handleMaxUploadSize(MaxUploadSizeExceededException e) {
        log.warn("Max upload size exceeded: {}", e.getMessage());
        return ResponseEntity.status(413)
                .body(new ErrorResponse("PAYLOAD_TOO_LARGE", "Request payload exceeds maximum allowed size of 1MB", null));
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<ErrorResponse> handleMessageNotReadable(HttpMessageNotReadableException e) {
        Throwable cause = e.getCause();
        while (cause != null) {
            if (cause instanceof PayloadTooLargeException) {
                log.warn("Payload size exceeded during reading: {}", cause.getMessage());
                return ResponseEntity.status(413)
                        .body(new ErrorResponse("PAYLOAD_TOO_LARGE", "Request payload exceeds maximum allowed size of 1MB", null));
            }
            cause = cause.getCause();
        }
        log.warn("Malformed JSON message: {}", e.getMessage());
        return ResponseEntity.status(400)
                .body(new ErrorResponse("MALFORMED_REQUEST", "Malformed or unreadable JSON request body", null));
    }

    @ExceptionHandler(HttpMediaTypeNotSupportedException.class)
    public ResponseEntity<ErrorResponse> handleMediaTypeNotSupported(HttpMediaTypeNotSupportedException e) {
        log.warn("Media type not supported: {}", e.getMessage());
        return ResponseEntity.status(415)
                .body(new ErrorResponse("UNSUPPORTED_MEDIA_TYPE", e.getMessage(), null));
    }

    @ExceptionHandler(NoResourceFoundException.class)
    public ResponseEntity<ErrorResponse> handleNoResourceFound(NoResourceFoundException e) {
        log.warn("Path not found: {}", e.getResourcePath());
        return ResponseEntity.status(404)
                .body(new ErrorResponse("NOT_FOUND", "Endpoint not found: " + e.getResourcePath(), null));
    }

    @ExceptionHandler(HttpRequestMethodNotSupportedException.class)
    public ResponseEntity<ErrorResponse> handleMethodNotSupported(HttpRequestMethodNotSupportedException e) {
        log.warn("Method not supported: {}", e.getMessage());
        return ResponseEntity.status(405)
                .body(new ErrorResponse("METHOD_NOT_ALLOWED", e.getMessage(), null));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ErrorResponse> handleGeneric(Exception e) {
        log.error("Unhandled internal server error", e);
        return ResponseEntity.status(500)
                .body(new ErrorResponse("INTERNAL_ERROR", "An internal error occurred", null));
    }
}
