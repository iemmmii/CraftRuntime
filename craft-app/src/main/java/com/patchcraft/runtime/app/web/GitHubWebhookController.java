package com.patchcraft.runtime.app.web;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.patchcraft.runtime.app.config.DrainStateManager;
import com.patchcraft.runtime.gateway.TaskBudgetTracker;
import com.patchcraft.runtime.orchestrator.domain.SubmitTaskCommand;
import com.patchcraft.runtime.orchestrator.entity.AgentTaskEntity;
import com.patchcraft.runtime.orchestrator.service.AuditLogService;
import com.patchcraft.runtime.orchestrator.service.TaskOrchestrationService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * GitHub Webhook receiver with HMAC-SHA256 `X-Hub-Signature-256` verification.
 * Triggers sandboxed PatchCraft tasks on:
 * 1. `issues` event (`action=labeled`, `label.name=patchcraft-fix`)
 * 2. `issue_comment` ChatOps event (`action=created`, body starting with `/patchcraft`, ignoring bots)
 */
@RestController
@RequestMapping("/api/webhooks")
public class GitHubWebhookController {
    private static final Pattern CHATOPS_PRIORITY_PATTERN = Pattern.compile("\\bpriority\\s*=\\s*(\\d+)\\b", Pattern.CASE_INSENSITIVE);

    private final TaskOrchestrationService orchestrationService;
    private final TaskBudgetTracker budgetTracker;
    private final DrainStateManager drainStateManager;
    private final AuditLogService auditLogService;
    private final ObjectMapper objectMapper;
    private final String webhookSecret;
    private final String triggerLabel;

    public GitHubWebhookController(
            TaskOrchestrationService orchestrationService,
            TaskBudgetTracker budgetTracker,
            DrainStateManager drainStateManager,
            AuditLogService auditLogService,
            ObjectMapper objectMapper,
            @Value("${craft.webhook.github-secret:craft-dev-webhook-secret}") String webhookSecret,
            @Value("${craft.webhook.trigger-label:patchcraft-fix}") String triggerLabel
    ) {
        this.orchestrationService = orchestrationService;
        this.budgetTracker = budgetTracker;
        this.drainStateManager = drainStateManager;
        this.auditLogService = auditLogService;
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

        JsonNode root = objectMapper.readTree(rawBody);
        String senderType = root.path("sender").path("type").asText("");
        String senderLogin = root.path("sender").path("login").asText("github-webhook");
        String action = root.path("action").asText("");

        boolean isIssueLabeled = "issues".equalsIgnoreCase(eventType)
                && "labeled".equalsIgnoreCase(action)
                && triggerLabel.equalsIgnoreCase(root.path("label").path("name").asText(""));

        String commentBody = root.path("comment").path("body").asText("").trim();
        String commentLower = commentBody.toLowerCase(java.util.Locale.ROOT);
        boolean startsWithPatchcraftCmd = commentLower.equals("/patchcraft")
                || commentLower.startsWith("/patchcraft ")
                || commentLower.startsWith("/patchcraft\n")
                || commentLower.startsWith("/patchcraft\r")
                || commentLower.startsWith("/patchcraft\t");
        boolean isChatOpsComment = "issue_comment".equalsIgnoreCase(eventType)
                && "created".equalsIgnoreCase(action)
                && startsWithPatchcraftCmd;

        if (!isIssueLabeled && !isChatOpsComment) {
            return ResponseEntity.ok(Map.of("ignored", true, "reason", "Event/action did not match trigger: " + eventType + "/" + action));
        }
        if (isChatOpsComment && "Bot".equalsIgnoreCase(senderType)) {
            return ResponseEntity.ok(Map.of("ignored", true, "reason", "Ignoring bot comment to prevent webhook loops"));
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

        int priority = 5;
        String extraInstruction = "";
        List<String> tags = new ArrayList<>();
        tags.add("github");
        if (issueNumber > 0) {
            tags.add("issue-" + issueNumber);
        }
        if (isChatOpsComment) {
            tags.add("chatops");
            Matcher m = CHATOPS_PRIORITY_PATTERN.matcher(commentBody);
            if (m.find()) {
                try {
                    priority = Math.max(1, Math.min(10, Integer.parseInt(m.group(1))));
                } catch (NumberFormatException ignored) {
                    priority = 5;
                }
            }
            extraInstruction = "\n\nChatOps command by @" + senderLogin + ":\n" + commentBody;
        }

        String problemStatement = "GitHub Issue #" + issueNumber + ": " + title + "\n\n" + body + extraInstruction;
        String tenantId = "gh-" + repoOwner;
        AgentTaskEntity task = orchestrationService.submitTask(
                SubmitTaskCommand.builder(tenantId, problemStatement)
                        .repoUrl(repoUrl)
                        .tokenBudget(120_000L)
                        .callbackUrl(commentsUrl)
                        .idempotencyKey(idempotencyKey)
                        .priority(priority)
                        .tags(tags)
                        .build()
        );
        budgetTracker.setBudget(task.getTaskId(), task.getTokenBudget());
        auditLogService.record(
                tenantId,
                "github:" + senderLogin,
                "GITHUB_WEBHOOK_TRIGGERED",
                task.getTaskId(),
                Map.of(
                        "event_type", eventType,
                        "issue_number", issueNumber,
                        "priority", priority,
                        "chatops", isChatOpsComment
                )
        );

        return ResponseEntity.status(HttpStatus.ACCEPTED).body(Map.of(
                "triggered", true,
                "trigger_mode", isChatOpsComment ? "chatops" : "label",
                "task_id", task.getTaskId(),
                "status", task.getStatus().name(),
                "priority", task.getPriority(),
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
