package com.patchcraft.runtime.common.contract;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

public record ApprovalDecision(
        @JsonProperty("approval_id") @NotBlank String approvalId,
        @JsonProperty("approved") @NotNull Boolean approved,
        @JsonProperty("modified_command") String modifiedCommand,
        @JsonProperty("comment") String comment,
        @JsonProperty("reviewer_id") String reviewerId
) {
}
