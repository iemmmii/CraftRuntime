package com.patchcraft.runtime.orchestrator.service;

import com.patchcraft.runtime.orchestrator.entity.TaskTemplateEntity;
import com.patchcraft.runtime.orchestrator.repository.TaskTemplateRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Reusable saved task template service supporting safe {{variable}} interpolation,
 * per-tenant scoping, and shared global ("*") organization templates.
 */
@Service
public class TaskTemplateService {
    public static final String GLOBAL_TENANT = "*";
    private static final Pattern VAR_PATTERN = Pattern.compile("\\{\\{\\s*([A-Za-z0-9_.-]+)\\s*}}");

    public record SaveTemplateCommand(
            String tenantId,
            String name,
            String description,
            String repoUrl,
            String problemTemplate,
            Long defaultTokenBudget,
            String defaultPrimaryModel,
            Integer defaultPriority,
            List<String> defaultTags,
            Integer defaultTimeoutSeconds,
            Integer defaultMaxRetries
    ) {}

    public record TemplateView(
            String templateId,
            String tenantId,
            boolean globalShared,
            String name,
            String description,
            String repoUrl,
            String problemTemplate,
            List<String> requiredVariables,
            long defaultTokenBudget,
            String defaultPrimaryModel,
            int defaultPriority,
            List<String> defaultTags,
            Integer defaultTimeoutSeconds,
            int defaultMaxRetries,
            String createdBy,
            Instant createdAt,
            Instant updatedAt
    ) {}

    private final TaskTemplateRepository templateRepo;

    public TaskTemplateService(TaskTemplateRepository templateRepo) {
        this.templateRepo = templateRepo;
    }

    @Transactional
    public TemplateView saveTemplate(SaveTemplateCommand cmd, String actor) {
        if (cmd == null) {
            throw new IllegalArgumentException("Template payload is required");
        }
        String tenantId = cmd.tenantId() == null || cmd.tenantId().isBlank() ? "default" : cmd.tenantId().trim();
        if (tenantId.length() > 64) {
            throw new IllegalArgumentException("tenantId exceeds 64 chars");
        }
        String name = cmd.name() == null ? "" : cmd.name().trim();
        if (name.isBlank() || name.length() > 128) {
            throw new IllegalArgumentException("Template name must be 1..128 characters");
        }
        String body = cmd.problemTemplate() == null ? "" : cmd.problemTemplate().trim();
        if (body.isBlank()) {
            throw new IllegalArgumentException("problemTemplate is required");
        }
        int priority = cmd.defaultPriority() != null ? cmd.defaultPriority() : 5;
        if (priority < 1 || priority > 10) {
            throw new IllegalArgumentException("defaultPriority must be in range 1..10");
        }
        int maxRetries = cmd.defaultMaxRetries() != null ? cmd.defaultMaxRetries() : 0;
        if (maxRetries < 0 || maxRetries > 3) {
            throw new IllegalArgumentException("defaultMaxRetries must be in range 0..3");
        }
        Integer timeout = cmd.defaultTimeoutSeconds();
        if (timeout != null && (timeout < 60 || timeout > 7200)) {
            throw new IllegalArgumentException("defaultTimeoutSeconds must be in range 60..7200");
        }
        long budget = cmd.defaultTokenBudget() != null ? cmd.defaultTokenBudget() : 100_000L;
        if (budget < 1_000L) {
            throw new IllegalArgumentException("defaultTokenBudget must be >= 1000");
        }

        Instant now = Instant.now();
        TaskTemplateEntity entity = templateRepo.findByTenantIdAndName(tenantId, name).orElseGet(() -> {
            TaskTemplateEntity created = new TaskTemplateEntity();
            created.setTemplateId("tpl_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12));
            created.setTenantId(tenantId);
            created.setName(name);
            created.setCreatedBy(actor);
            created.setCreatedAt(now);
            return created;
        });

        entity.setDescription(cmd.description() != null ? cmd.description().trim() : null);
        entity.setRepoUrl(cmd.repoUrl() != null && !cmd.repoUrl().isBlank() ? cmd.repoUrl().trim() : null);
        entity.setProblemTemplate(body);
        entity.setDefaultTokenBudget(budget);
        entity.setDefaultPrimaryModel(
                cmd.defaultPrimaryModel() != null && !cmd.defaultPrimaryModel().isBlank()
                        ? cmd.defaultPrimaryModel().trim() : null
        );
        entity.setDefaultPriority(priority);
        entity.setDefaultTagsCsv(normalizeTagsCsv(cmd.defaultTags()));
        entity.setDefaultTimeoutSeconds(timeout);
        entity.setDefaultMaxRetries(maxRetries);
        entity.setUpdatedAt(now);

        return toView(templateRepo.save(entity));
    }

    public List<TemplateView> listTemplates(String tenantId, boolean allForAdmin) {
        List<TaskTemplateEntity> rows;
        if (allForAdmin && (tenantId == null || tenantId.isBlank())) {
            rows = templateRepo.findAllByOrderByUpdatedAtDesc();
        } else {
            String clean = tenantId == null || tenantId.isBlank() ? "default" : tenantId.trim();
            rows = templateRepo.findByTenantIdInOrderByUpdatedAtDesc(List.of(clean, GLOBAL_TENANT));
        }
        return rows.stream().map(this::toView).toList();
    }

    public TaskTemplateEntity requireTemplate(String templateId) {
        return templateRepo.findById(templateId)
                .orElseThrow(() -> new NoSuchElementException("Task template not found: " + templateId));
    }

    @Transactional
    public void deleteTemplate(String templateId) {
        TaskTemplateEntity entity = requireTemplate(templateId);
        templateRepo.delete(entity);
    }

    public static List<String> extractVariables(String problemTemplate) {
        if (problemTemplate == null || problemTemplate.isBlank()) {
            return List.of();
        }
        LinkedHashSet<String> vars = new LinkedHashSet<>();
        Matcher m = VAR_PATTERN.matcher(problemTemplate);
        while (m.find()) {
            vars.add(m.group(1));
        }
        return new ArrayList<>(vars);
    }

    public static String renderProblemStatement(String problemTemplate, Map<String, String> variables) {
        Map<String, String> safeVars = variables != null ? variables : Map.of();
        List<String> missing = new ArrayList<>();
        Matcher m = VAR_PATTERN.matcher(problemTemplate);
        StringBuilder sb = new StringBuilder();
        while (m.find()) {
            String key = m.group(1);
            String val = safeVars.get(key);
            if (val == null || val.isBlank()) {
                if (!missing.contains(key)) {
                    missing.add(key);
                }
                m.appendReplacement(sb, Matcher.quoteReplacement(m.group(0)));
            } else {
                m.appendReplacement(sb, Matcher.quoteReplacement(val));
            }
        }
        m.appendTail(sb);
        if (!missing.isEmpty()) {
            throw new IllegalArgumentException("Missing required template variable(s): " + String.join(", ", missing));
        }
        return sb.toString();
    }

    public List<String> parseTags(String csv) {
        if (csv == null || csv.isBlank()) {
            return List.of();
        }
        List<String> out = new ArrayList<>();
        for (String p : csv.split(",")) {
            String t = p.trim();
            if (!t.isBlank()) {
                out.add(t);
            }
        }
        return out;
    }

    private static String normalizeTagsCsv(List<String> tags) {
        if (tags == null || tags.isEmpty()) {
            return null;
        }
        LinkedHashSet<String> clean = new LinkedHashSet<>();
        for (String t : tags) {
            if (t == null) continue;
            String norm = t.trim().toLowerCase(Locale.ROOT);
            if (!norm.isBlank() && norm.length() <= 48) {
                clean.add(norm);
            }
        }
        return clean.isEmpty() ? null : "," + String.join(",", clean) + ",";
    }

    public TemplateView toView(TaskTemplateEntity e) {
        return new TemplateView(
                e.getTemplateId(),
                e.getTenantId(),
                GLOBAL_TENANT.equals(e.getTenantId()),
                e.getName(),
                e.getDescription(),
                e.getRepoUrl(),
                e.getProblemTemplate(),
                extractVariables(e.getProblemTemplate()),
                e.getDefaultTokenBudget(),
                e.getDefaultPrimaryModel(),
                e.getDefaultPriority(),
                parseTags(e.getDefaultTagsCsv()),
                e.getDefaultTimeoutSeconds(),
                e.getDefaultMaxRetries(),
                e.getCreatedBy(),
                e.getCreatedAt(),
                e.getUpdatedAt()
        );
    }
}
