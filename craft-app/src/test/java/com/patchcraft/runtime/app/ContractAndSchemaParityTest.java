package com.patchcraft.runtime.app;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.patchcraft.runtime.common.contract.CommandType;
import com.patchcraft.runtime.common.contract.EventType;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Automated guard ensuring:
 * 1. Java craft-common contract enums stay 1:1 synchronized with shared contracts/*.schema.json
 * 2. All Flyway SQL migrations avoid H2-only types (e.g., CLOB) so production MySQL 8 migrates cleanly.
 */
class ContractAndSchemaParityTest {

    private final ObjectMapper mapper = new ObjectMapper();

    private Path resolveContractsDir() {
        Path direct = Path.of("contracts");
        if (Files.isDirectory(direct)) {
            return direct;
        }
        Path parent = Path.of("..", "contracts");
        if (Files.isDirectory(parent)) {
            return parent;
        }
        throw new IllegalStateException("Could not locate contracts/ directory from " + Path.of("").toAbsolutePath());
    }

    private Set<String> readEnumValues(JsonNode node) {
        Set<String> out = new HashSet<>();
        for (JsonNode elem : node) {
            out.add(elem.asText());
        }
        return out;
    }

    @Test
    void javaContractEnumsMatchSharedJsonSchemasOneToOne() throws Exception {
        Path contracts = resolveContractsDir();

        JsonNode eventSchema = mapper.readTree(Files.readString(contracts.resolve("agent_event.schema.json")));
        Set<String> schemaEventTypes = readEnumValues(eventSchema.path("properties").path("event_type").path("enum"));
        Set<String> javaEventTypes = Arrays.stream(EventType.values()).map(Enum::name).collect(java.util.stream.Collectors.toSet());
        assertThat(javaEventTypes).containsExactlyInAnyOrderElementsOf(schemaEventTypes);

        JsonNode cmdSchema = mapper.readTree(Files.readString(contracts.resolve("task_command.schema.json")));
        Set<String> schemaCmdTypes = readEnumValues(cmdSchema.path("properties").path("command_type").path("enum"));
        Set<String> javaCmdTypes = Arrays.stream(CommandType.values()).map(Enum::name).collect(java.util.stream.Collectors.toSet());
        assertThat(javaCmdTypes).containsExactlyInAnyOrderElementsOf(schemaCmdTypes);
    }

    @Test
    void flywayMigrationsUseMySql8CompatibleDdlTypes() throws Exception {
        Pattern forbiddenNonMySqlType = Pattern.compile("\\b(CLOB|NCLOB|NVARCHAR2|SERIAL)\\b", Pattern.CASE_INSENSITIVE);
        for (String migration : new String[]{
                "db/migration/V1__init_craft_runtime.sql",
                "db/migration/V2__webhook_outbox.sql",
                "db/migration/V3__task_idempotency_key.sql",
                "db/migration/V4__audit_log.sql",
                "db/migration/V5__tenant_policy.sql",
                "db/migration/V6__tenant_api_key.sql",
                "db/migration/V7__task_priority_and_tags.sql",
                "db/migration/V8__llm_usage_ledger.sql",
                "db/migration/V9__task_retry_and_sla.sql",
                "db/migration/V10__tenant_webhook_secret.sql",
                "db/migration/V11__task_template.sql",
                "db/migration/V12__task_schedule.sql",
                "db/migration/V13__worker_registry.sql",
                "db/migration/V14__worker_capabilities.sql",
                "db/migration/V15__task_config_fencing_and_artifacts.sql",
                "db/migration/V16__repair_verdict_and_base_commit.sql",
                "db/migration/V17__repair_review.sql",
                "db/migration/V18__repair_revisions_and_dispatch_recovery.sql"
        }) {
            String sql = new ClassPathResource(migration).getContentAsString(StandardCharsets.UTF_8);
            assertThat(forbiddenNonMySqlType.matcher(sql).find())
                    .as("Migration %s must not contain non-MySQL-8 column types", migration)
                    .isFalse();
            assertThat(sql).isNotBlank();
        }
    }

    @Test
    void kubernetesDeploymentWiresHealthProbesAndPreStopGracefulDrain() throws Exception {
        Path k8sFile = Path.of("k8s", "deployment.yaml");
        if (!Files.isRegularFile(k8sFile)) {
            k8sFile = Path.of("..", "k8s", "deployment.yaml");
        }
        String yaml = Files.readString(k8sFile, StandardCharsets.UTF_8);
        assertThat(yaml).contains("/actuator/health");
        assertThat(yaml).contains("/api/system/drain?enabled=true");
        assertThat(yaml).contains("X-Craft-Internal-Token");
        assertThat(yaml).contains("PodDisruptionBudget");
        assertThat(yaml).contains("HorizontalPodAutoscaler");
    }
}
