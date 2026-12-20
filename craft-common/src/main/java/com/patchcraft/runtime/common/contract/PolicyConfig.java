package com.patchcraft.runtime.common.contract;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

public record PolicyConfig(
        @JsonProperty("require_approval_patterns") List<String> requireApprovalPatterns,
        @JsonProperty("protected_paths") List<String> protectedPaths,
        @JsonProperty("deny_patterns") List<String> denyPatterns
) {
    public static PolicyConfig defaults() {
        return new PolicyConfig(
                List.of("git push", "rm -rf", "DROP TABLE"),
                List.of(".github/workflows/", "application-prod.yml"),
                List.of("rm -rf /", "mkfs\\.")
        );
    }
}
