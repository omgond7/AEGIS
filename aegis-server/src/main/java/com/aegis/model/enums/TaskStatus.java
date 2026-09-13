package com.aegis.model.enums;

public enum TaskStatus {
    PENDING, QUEUED, LEASED, RUNNING, SUCCEEDED, FAILED, TIMED_OUT, DEAD_LETTERED, CANCELLED;

    public boolean isTerminal() {
        return this == SUCCEEDED || this == FAILED || this == TIMED_OUT
               || this == DEAD_LETTERED || this == CANCELLED;
    }

    public boolean isActive() {
        return this == LEASED || this == RUNNING;
    }
}
