package com.patchcraft.runtime.orchestrator.service;

import com.patchcraft.runtime.common.contract.TaskStatus;

/**
 * Spring domain event emitted whenever a task transitions to a terminal state (COMPLETED / FAILED / CANCELLED),
 * allowing downstream components like TaskBudgetTracker to evict in-memory entries and prevent heap leaks.
 */
public record TaskTerminalEvent(String taskId, TaskStatus terminalStatus) {}
