package com.patchcraft.runtime.registry;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Validates, hashes (SHA-256), and versions MCP server manifests distributed to PatchCraft workers.
 */
@Service
public class McpRegistryService {
    public static final int MAX_MANIFEST_BYTES = 256 * 1024;
    public static final int MAX_TOOLS_PER_MANIFEST = 128;
    private static final Pattern SAFE_IDENT = Pattern.compile("^[a-zA-Z0-9._-]{1,64}$");

    private final McpRegistryRepository repository;
    private final ObjectMapper objectMapper;

    public McpRegistryService(McpRegistryRepository repository, ObjectMapper objectMapper) {
        this.repository = repository;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public McpRegistryEntity registerManifest(String manifestJson) {
        if (manifestJson == null || manifestJson.isBlank()) {
            throw new IllegalArgumentException("Manifest payload must not be empty.");
        }
        if (manifestJson.getBytes(StandardCharsets.UTF_8).length > MAX_MANIFEST_BYTES) {
            throw new IllegalArgumentException("Manifest exceeds maximum allowed size of " + MAX_MANIFEST_BYTES + " bytes.");
        }
        try {
            JsonNode root = objectMapper.readTree(manifestJson);
            String serverName = root.path("server_name").asText("").trim();
            String version = root.path("version").asText("").trim();
            JsonNode tools = root.path("tools");

            if (serverName.isEmpty() || version.isEmpty()) {
                throw new IllegalArgumentException("Manifest must specify non-empty 'server_name' and 'version'.");
            }
            if (!SAFE_IDENT.matcher(serverName).matches() || !SAFE_IDENT.matcher(version).matches()) {
                throw new IllegalArgumentException("'server_name' and 'version' must match ^[a-zA-Z0-9._-]{1,64}$.");
            }
            if (!tools.isArray() || tools.isEmpty()) {
                throw new IllegalArgumentException("Manifest must declare a non-empty 'tools' array.");
            }
            if (tools.size() > MAX_TOOLS_PER_MANIFEST) {
                throw new IllegalArgumentException("Manifest declares too many tools (max " + MAX_TOOLS_PER_MANIFEST + ").");
            }
            for (JsonNode tool : tools) {
                if (tool.path("name").asText("").isBlank()) {
                    throw new IllegalArgumentException("Each MCP tool must declare a non-empty 'name'.");
                }
                JsonNode schema = tool.has("inputSchema") ? tool.get("inputSchema") : tool.get("input_schema");
                if (schema == null || !"object".equals(schema.path("type").asText(""))) {
                    throw new IllegalArgumentException("Tool '" + tool.path("name").asText() + "' requires an object inputSchema.");
                }
            }

            if (repository.findByServerNameAndVersion(serverName, version).isPresent()) {
                throw new IllegalArgumentException("MCP server " + serverName + "@" + version + " already registered.");
            }

            String canonical = objectMapper.writeValueAsString(root);
            String sha256 = sha256Hex(canonical);

            McpRegistryEntity entity = new McpRegistryEntity();
            entity.setServerName(serverName);
            entity.setVersion(version);
            entity.setToolCount(tools.size());
            entity.setSha256Checksum(sha256);
            entity.setManifestJson(canonical);
            entity.setEnabled(true);
            entity.setCreatedAt(Instant.now());
            return repository.save(entity);
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalArgumentException("Invalid MCP manifest JSON: " + e.getMessage(), e);
        }
    }

    @Transactional(readOnly = true)
    public List<McpRegistryEntity> listActiveManifests() {
        return repository.findByEnabledTrueOrderByServerNameAsc();
    }

    @Transactional(readOnly = true)
    public List<McpRegistryEntity> listVersions(String serverName) {
        if (serverName == null || serverName.isBlank()) {
            throw new IllegalArgumentException("serverName must not be blank");
        }
        return repository.findByServerNameOrderByCreatedAtDesc(serverName.trim());
    }

    @Transactional(readOnly = true)
    public List<McpRegistryEntity> searchActiveManifests(String query) {
        List<McpRegistryEntity> active = repository.findByEnabledTrueOrderByServerNameAsc();
        if (query == null || query.isBlank()) {
            return active;
        }
        String needle = query.trim().toLowerCase(java.util.Locale.ROOT);
        return active.stream()
                .filter(m -> (m.getServerName() != null && m.getServerName().toLowerCase(java.util.Locale.ROOT).contains(needle))
                        || (m.getVersion() != null && m.getVersion().toLowerCase(java.util.Locale.ROOT).contains(needle))
                        || (m.getManifestJson() != null && m.getManifestJson().toLowerCase(java.util.Locale.ROOT).contains(needle)))
                .toList();
    }

    @Transactional
    public McpRegistryEntity deactivateManifest(Long id) {
        McpRegistryEntity entity = repository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("MCP manifest not found: " + id));
        if (entity.isEnabled()) {
            entity.setEnabled(false);
            return repository.saveAndFlush(entity);
        }
        return entity;
    }

    private static String sha256Hex(String input) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        byte[] hash = digest.digest(input.getBytes(StandardCharsets.UTF_8));
        return HexFormat.of().formatHex(hash);
    }
}
