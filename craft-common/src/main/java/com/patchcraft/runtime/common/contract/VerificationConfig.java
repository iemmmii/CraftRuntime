package com.patchcraft.runtime.common.contract;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Task-level verification policy carried in TaskCommand and persisted on AgentTaskEntity (Flyway V16).
 */
public record VerificationConfig(
        @JsonProperty("mode") String mode,
        @JsonProperty("verify_command") String verifyCommand,
        @JsonProperty("regression_command") String regressionCommand
) {
    public static final String MODE_OPTIONAL = "OPTIONAL";
    public static final String MODE_STRICT_TESTS = "STRICT_TESTS";

    public static VerificationConfig optional() {
        return new VerificationConfig(MODE_OPTIONAL, null, null);
    }

    public static VerificationConfig strict(String verifyCommand, String regressionCommand) {
        return new VerificationConfig(MODE_STRICT_TESTS, verifyCommand, regressionCommand);
    }

    public static String normalizeMode(String raw) {
        if (raw == null || raw.isBlank()) {
            return MODE_OPTIONAL;
        }
        String up = raw.trim().toUpperCase(java.util.Locale.ROOT);
        if (MODE_STRICT_TESTS.equals(up)) {
            return MODE_STRICT_TESTS;
        }
        if (MODE_OPTIONAL.equals(up)) {
            return MODE_OPTIONAL;
        }
        throw new IllegalArgumentException("Unsupported verificationMode '" + raw + "'; expected OPTIONAL or STRICT_TESTS");
    }
}
