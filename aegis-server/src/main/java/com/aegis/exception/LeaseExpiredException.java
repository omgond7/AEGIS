package com.aegis.exception;

public class LeaseExpiredException extends ConflictException {
    public LeaseExpiredException(String message) {
        super("LEASE_EXPIRED", message);
    }
}
