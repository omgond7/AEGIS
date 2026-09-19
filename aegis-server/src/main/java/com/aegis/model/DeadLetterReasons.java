package com.aegis.model;

/**
 * Utility for formatting standardized, descriptive reasons for Dead-Letter Queue entries.
 */
public final class DeadLetterReasons {

    private DeadLetterReasons() {
        // Utility class
    }

    /**
     * Formats a descriptive reason for retry exhaustion.
     * Example: "retry exhaustion: 3/3"
     *
     * @param totalAttempts total attempts made (including initial execution)
     * @param maxRetries    maximum configured retries
     * @return descriptive reason string
     */
    public static String retryExhaustion(int totalAttempts, int maxRetries) {
        int maxAttempts = Math.max(totalAttempts, maxRetries + 1);
        return String.format("retry exhaustion: %d/%d", totalAttempts, maxAttempts);
    }

    /**
     * Formats a descriptive reason for timeout exhaustion.
     * Example: "timeout exhaustion: 3/3"
     *
     * @param totalAttempts total attempts made (including initial execution)
     * @param maxRetries    maximum configured retries
     * @return descriptive reason string
     */
    public static String timeoutExhaustion(int totalAttempts, int maxRetries) {
        int maxAttempts = Math.max(totalAttempts, maxRetries + 1);
        return String.format("timeout exhaustion: %d/%d", totalAttempts, maxAttempts);
    }

    /**
     * Formats a descriptive reason for permanent failure.
     *
     * @param details error or reason details
     * @return descriptive reason string
     */
    public static String permanentFailure(String details) {
        return (details != null && !details.isBlank())
                ? "permanent failure: " + details
                : "permanent failure";
    }
}
