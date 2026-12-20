package com.patchcraft.runtime.app.web;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.patchcraft.runtime.app.config.DrainStateManager;
import com.patchcraft.runtime.gateway.TaskBudgetTracker;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;
import com.patchcraft.runtime.orchestrator.service.TaskOrchestrationService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Map;

/**
 * GitHub Webhook receiver with HMAC-SHA256 `X-Hub-Signature-256` verification.
 * Automatically triggers a sandboxed PatchCraft task when an issue is labeled `patchcraft-fix`.
 */
@RestController
@RequestMapping("/api/webhooks")
public class GitHubWebhookController {
    private final TaskOrchestrationService orchestrationService;
    private final TaskBudgetTracker budgetTracker;
    private final DrainStateManager drainStateManager;
    private final ObjectMapper objectMapper;
    private final String webhookSecret;
    private final String triggerLabel;

    public GitHubWebhookController(
            TaskOrchestrationService orchestrationService,
            TaskBudgetTracker budgetTracker,
            DrainStateManager drainStateManager,
            ObjectMapper objectMapper,
            @Value("${craft.webhook.github-secret:craft-dev-webhook-secret}") String webhookSecret,
            @Value("${craft.webhook.trigger-label:patchcraft-fix}") String triggerLabel
    ) {
        this.orchestrationService = orchestrationService;
        this.budgetTracker = budgetTracker;
        this.drainStateManager = drainStateManager;
        this.objectMapper = objectMapper;
        this.webhookSecret = webhookSecret;
        this.triggerLabel = triggerLabel;
    }

    @PostMapping("/github")
    public ResponseEntity<Map<String, Object>> handleGitHubWebhook(
            @RequestHeader(value = "X-GitHub-Event", defaultValue = "") String eventType,
            @RequestHeader(value = "X-GitHub-Delivery", required = false) String deliveryId,
            @RequestHeader(value = "X-Hub-Signature-256", required = false) String signatureHeader,
            @RequestBody String rawBody
    ) throws Exception {
        if (!verifyHmacSha256(rawBody, signatureHeader, webhookSecret)) {
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED)
                    .body(Map.of("error", "INVALID_SIGNATURE", "message", "Invalid X-Hub-Signature-256"));
        }

        if (drainStateManager.isDraining()) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .header("Retry-After", "30")
                    .body(Map.of("error", "NODE_DRAINING", "message", "CraftRuntime node is draining; retry against healthy replica", "retry_after_seconds", 30));
        }

        if (!"issues".equalsIgnoreCase(eventType)) {
            return ResponseEntity.ok(Map.of("ignored", true, "reason", "Unsupported event: " + eventType));
        }

        JsonNode root = objectMapper.readTree(rawBody);
        String action = root.path("action").asText("");
        String appliedLabel = root.path("label").path("name").asText("");
        if (!"labeled".equalsIgnoreCase(action) || !triggerLabel.equalsIgnoreCase(appliedLabel)) {
            return ResponseEntity.ok(Map.of("ignored", true, "reason", "Action/label did not match trigger"));
        }

        String repoUrl = root.path("repository").path("clone_url").asText("");
        String repoOwner = root.path("repository").path("owner").path("login").asText("github-org");
        int issueNumber = root.path("issue").path("number").asInt(0);
        String title = root.path("issue").path("title").asText("");
        String body = root.path("issue").path("body").asText("");
        String commentsUrl = root.path("issue").path("comments_url").asText(null);
        String idempotencyKey = (deliveryId != null && !deliveryId.isBlank())
                ? "gh-delivery:" + deliveryId.trim()
                : null;

        String problemStatement = "GitHub Issue #" + issueNumber + ": " + title + "\n\n" + body;
        AgentTaskEntity task = orchestrationService.submitTask(
                "gh-" + repoOwner,
                repoUrl,
                problemStatement,
                120_000L,
                null,
                null,
                null,
                commentsUrl,
                idempotencyKey
        );
        budgetTracker.setBudget(task.getTaskId(), task.getTokenBudget());

        return ResponseEntity.status(HttpStatus.ACCEPTED).body(Map.of(
                "triggered", true,
                "task_id", task.getTaskId(),
                "status", task.getStatus().name(),
                "issue_number", issueNumber
        ));
    }

    public static boolean verifyHmacSha256(String payload, String signatureHeader, String secret) throws Exception {
        if (signatureHeader == null || !signatureHeader.startsWith("sha256=")) {
            return false;
        }
        String expected = "sha256=" + computeHmacSha256Hex(payload, secret);
        return MessageDigest.isEqual(
                expected.getBytes(StandardCharsets.UTF_8),
                signatureHeader.getBytes(StandardCharsets.UTF_8)
        );
    }

    public static String computeHmacSha256Hex(String payload, String secret) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        byte[] digest = mac.doFinal(payload.getBytes(StandardCharsets.UTF_8));
        return HexFormat.of().formatHex(digest);
    }
}
