package com.patchcraft.runtime.common.contract;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Task-level verification policy carried in TaskCommand and persisted on AgentTaskEntity (Flyway V16).
 * Enforces explicit mode validation and safe-command guardrails for managed verification execution (P0 #3/#4).
 */
public record VerificationConfig(
        @JsonProperty("mode") String mode,
        @JsonProperty("verify_command") String verifyCommand,
        @JsonProperty("regression_command") String regressionCommand
) {
    public static final String MODE_OPTIONAL = "OPTIONAL";
    public static final String MODE_STRICT_TESTS = "STRICT_TESTS";

    private static final int MAX_COMMAND_LENGTH = 512;

    /** Allowlisted build/test runner base executable names permitted per `&&` segment in managed verification commands. */
    private static final Set<String> ALLOWED_EXECUTABLES = Set.of(
            "pytest", "py.test", "python", "python3",
            "mvn", "mvnw", "gradle", "gradlew", "javac", "java",
            "npm", "pnpm", "yarn", "npx", "vitest", "jest", "tsc",
            "go", "cargo", "ctest", "make", "dotnet", "unittest", "mkdir"
    );

    /** Disallowed shell metacharacters & injection operators (multi-step build+test uses `&&` only). */
    private static final Pattern FORBIDDEN_SHELL_SYNTAX = Pattern.compile(
            "[\\r\\n\\u0000;`<>]|\\$\\(|\\|\\||\\|"
    );

    /** Disallowed destructive, network-exfil, privilege-escalation, or inline-eval patterns. */
    private static final Pattern FORBIDDEN_HIGH_RISK = Pattern.compile(
            "(?i)(?:\\brm\\s+-[a-z]*[rf]|\\bcurl\\b|\\bwget\\b|\\bnc\\b|\\bnetcat\\b|"
                    + "\\bsudo\\b|\\bchmod\\b|\\bchown\\b|\\bgit\\s+push\\b|\\beval\\b|"
                    + "169\\.254\\.169\\.254|metadata\\.google\\.internal|/etc/passwd|/etc/shadow|"
                    + "\\b(?:sh|bash|zsh|cmd|powershell|pwsh)\\s+-c\\b|"
                    + "\\bpython3?(?:\\.exe)?\\s+(?:-[a-zA-Z]+\\s+)*-c\\b|"
                    + "\\bnode(?:\\.exe)?\\s+-e\\b)"
    );

    public static VerificationConfig optional() {
        return new VerificationConfig(MODE_OPTIONAL, null, null);
    }

    public static VerificationConfig strict(String verifyCommand, String regressionCommand) {
        return validateAndNormalize(MODE_STRICT_TESTS, verifyCommand, regressionCommand);
    }

    public static VerificationConfig validateAndNormalize(
            String rawMode,
            String rawVerifyCommand,
            String rawRegressionCommand
    ) {
        String normMode = normalizeMode(rawMode);
        String cleanVerify = validateCommand("verifyCommand", rawVerifyCommand);
        String cleanRegr = validateCommand("regressionCommand", rawRegressionCommand);
        return new VerificationConfig(normMode, cleanVerify, cleanRegr);
    }

    public static String normalizeMode(String raw) {
        if (raw == null || raw.isBlank()) {
            return MODE_OPTIONAL;
        }
        String up = raw.trim().toUpperCase(Locale.ROOT);
        if (MODE_STRICT_TESTS.equals(up)) {
            return MODE_STRICT_TESTS;
        }
        if (MODE_OPTIONAL.equals(up)) {
            return MODE_OPTIONAL;
        }
        throw new IllegalArgumentException("Unsupported verificationMode '" + raw + "'; expected OPTIONAL or STRICT_TESTS");
    }

    /**
     * Validates a managed verification/regression command against command-injection, network exfiltration,
     * and non-allowlisted executable abuse while permitting standard multi-step build+test chains (`&&`).
     */
    public static String validateCommand(String fieldName, String rawCommand) {
        if (rawCommand == null || rawCommand.isBlank()) {
            return null;
        }
        String cmd = rawCommand.trim();
        if (cmd.length() > MAX_COMMAND_LENGTH) {
            throw new IllegalArgumentException(fieldName + " exceeds max length of " + MAX_COMMAND_LENGTH + " chars");
        }
        if (FORBIDDEN_SHELL_SYNTAX.matcher(cmd).find()) {
            throw new IllegalArgumentException(
                    fieldName + " contains forbidden shell control operators (allowed chain operator: '&&' only)"
            );
        }
        if (FORBIDDEN_HIGH_RISK.matcher(cmd).find()) {
            throw new IllegalArgumentException(
                    fieldName + " contains disallowed high-risk command or inline execution pattern"
            );
        }
        String[] segments = cmd.split("&&");
        for (String seg : segments) {
            String trimmed = seg.trim();
            if (trimmed.isEmpty()) {
                throw new IllegalArgumentException(fieldName + " contains an empty '&&' command segment");
            }
            String exe = extractExecutableBaseName(trimmed);
            if (!ALLOWED_EXECUTABLES.contains(exe)) {
                throw new IllegalArgumentException(
                        fieldName + " executable '" + exe + "' is not in the managed verification allowlist"
                );
            }
        }
        return cmd;
    }

    private static String extractExecutableBaseName(String segment) {
        String firstToken;
        if (segment.startsWith("\"")) {
            int close = segment.indexOf('"', 1);
            firstToken = close > 1 ? segment.substring(1, close) : segment.substring(1);
        } else if (segment.startsWith("'")) {
            int close = segment.indexOf('\'', 1);
            firstToken = close > 1 ? segment.substring(1, close) : segment.substring(1);
        } else {
            int space = segment.indexOf(' ');
            firstToken = space > 0 ? segment.substring(0, space) : segment;
        }
        String normalized = firstToken.replace('\\', '/');
        int lastSlash = normalized.lastIndexOf('/');
        String base = (lastSlash >= 0 ? normalized.substring(lastSlash + 1) : normalized)
                .trim()
                .toLowerCase(Locale.ROOT);
        for (String ext : new String[]{".exe", ".cmd", ".bat", ".sh"}) {
            if (base.endsWith(ext) && base.length() > ext.length()) {
                base = base.substring(0, base.length() - ext.length());
            }
        }
        return base;
    }
}
