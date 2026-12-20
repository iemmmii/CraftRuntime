package com.patchcraft.runtime.orchestrator.dispatch;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.patchcraft.runtime.common.contract.TaskCommand;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.Map;

/**
 * Production Redis Stream dispatcher pushing TaskCommand JSON payloads to `agent:commands`
 * consumed by PatchCraft Python workers.
 */
public class RedisStreamCommandDispatcher implements CommandDispatcher {
    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final String streamKey;

    public RedisStreamCommandDispatcher(StringRedisTemplate redisTemplate, ObjectMapper objectMapper, String streamKey) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.streamKey = streamKey;
    }

    @Override
    public void dispatch(TaskCommand command) {
        try {
            String json = objectMapper.writeValueAsString(command);
            Map<String, String> fields = Map.of(
                    "task_id", command.taskId(),
                    "command_type", command.commandType().name(),
                    "payload", json
            );
            RecordId id = redisTemplate.opsForStream().add(StreamRecords.string(fields).withStreamKey(streamKey));
            if (id == null) {
                throw new IllegalStateException("Redis XADD returned null RecordId for task " + command.taskId());
            }
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Failed to serialize TaskCommand", e);
        }
    }
}
