package com.aegis.dto.response;

public record ErrorResponse(
    String code,
    String message,
    Object details
) {}
