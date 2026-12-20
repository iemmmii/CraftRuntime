package com.patchcraft.runtime.gateway;

import java.util.Locale;

/**
 * Routes LLM calls based on X-Agent-Role header:
 * - compressor / subagent -> fastModel (cost-optimized)
 * - planner / executor / default -> primaryModel (high-reasoning)
 */
public class RoleBasedModelRouter {
    private final LlmGatewayProperties props;

    public RoleBasedModelRouter(LlmGatewayProperties props) {
        this.props = props;
    }

    public String resolveModel(String agentRole, String requestedModel) {
        if (agentRole != null && !agentRole.isBlank()) {
            String normalized = agentRole.trim().toLowerCase(Locale.ROOT);
            if ("compressor".equals(normalized) || "subagent".equals(normalized)) {
                return props.getFastModel();
            }
            if ("planner".equals(normalized) || "executor".equals(normalized)) {
                return props.getPrimaryModel();
            }
        }
        return (requestedModel != null && !requestedModel.isBlank()) ? requestedModel : props.getPrimaryModel();
    }
}
