// QueueStateMachine — Raft-replicated state machine for queue operations
//
// Extends RaftStateMachineBase to provide consensus-based queue state
// replication across cluster nodes. Queue operations (send, receive, delete,
// visibility changes) are proposed as Raft commands and applied deterministically.

import { RaftStateMachineBase } from 'distributed-core';
import type { RaftLogEntry } from 'distributed-core';
import type { InternalMessage } from './QueueInstance.js';

// Command types for queue operations
export interface QueueSendCommand {
  readonly type: 'queue-send';
  readonly queueName: string;
  readonly message: InternalMessage;
  readonly delayUntilMs?: number;
}

export interface QueueReceiveCommand {
  readonly type: 'queue-receive';
  readonly queueName: string;
  readonly leaseId: string;
  readonly visibilityTimeoutMs: number;
  readonly nowMs: number;
}

export interface QueueDeleteCommand {
  readonly type: 'queue-delete';
  readonly queueName: string;
  readonly messageId: string;
  readonly leaseId: string;
}

export interface QueueVisibilityCommand {
  readonly type: 'queue-visibility';
  readonly queueName: string;
  readonly messageId: string;
  readonly leaseId: string;
  readonly newVisibilityTimeoutMs: number;
  readonly nowMs: number;
}

export type QueueCommand =
  | QueueSendCommand
  | QueueReceiveCommand
  | QueueDeleteCommand
  | QueueVisibilityCommand;

// Result types
export interface QueueSendResult {
  messageId: string;
  success: boolean;
}

export interface QueueReceiveResult {
  messages: InternalMessage[];
  leaseIds: string[];
}

export interface QueueDeleteResult {
  success: boolean;
}

export interface QueueVisibilityResult {
  success: boolean;
}

export type QueueCommandResult =
  | QueueSendResult
  | QueueReceiveResult
  | QueueDeleteResult
  | QueueVisibilityResult;

/**
 * QueueStateMachine - Raft-replicated queue state
 *
 * TODO: Full implementation required (task #646 subtasks):
 * 1. ✓ Command types defined
 * 2. ⧗ applyCommand() implementation for each command type
 * 3. ⧗ State management (pending messages, in-flight leases, DLQ routing)
 * 4. ⧗ Snapshot export/import for state recovery
 * 5. ⧗ Integration with existing QueueInstance primitives
 * 6. ⧗ Tests for deterministic replay and consensus
 *
 * This stub defines the command interface. The actual state machine logic
 * will be implemented in follow-up commits per operator approval (handoff #153).
 */
export class QueueStateMachine extends RaftStateMachineBase<QueueCommand, QueueCommandResult> {
  private pendingMessages: Map<string, Map<string, InternalMessage>> = new Map(); // queueName -> messageId -> message
  private inflightLeases: Map<string, Map<string, { message: InternalMessage; expiresAt: number }>> = new Map(); // queueName -> leaseId -> lease

  constructor() {
    super();
  }

  /**
   * Apply a queue command deterministically.
   * All replicas execute the same command sequence in log order.
   */
  protected async applyCommand(
    command: QueueCommand,
    entry: RaftLogEntry<QueueCommand>
  ): Promise<QueueCommandResult> {
    switch (command.type) {
      case 'queue-send':
        return this.applySend(command, entry);
      case 'queue-receive':
        return this.applyReceive(command, entry);
      case 'queue-delete':
        return this.applyDelete(command, entry);
      case 'queue-visibility':
        return this.applyVisibility(command, entry);
      default:
        throw new Error(`Unknown command type: ${(command as any).type}`);
    }
  }

  private async applySend(command: QueueSendCommand, entry: RaftLogEntry<QueueCommand>): Promise<QueueSendResult> {
    // TODO: Implement send logic
    // - Add message to pending queue
    // - Handle FIFO ordering if configured
    // - Route to DelayedStore if delayUntilMs set
    // - Check max queue size limits
    const { queueName, message } = command;

    if (!this.pendingMessages.has(queueName)) {
      this.pendingMessages.set(queueName, new Map());
    }

    const queueMessages = this.pendingMessages.get(queueName)!;
    queueMessages.set(message.message_id, message);

    return {
      messageId: message.message_id,
      success: true,
    };
  }

  private async applyReceive(command: QueueReceiveCommand, entry: RaftLogEntry<QueueCommand>): Promise<QueueReceiveResult> {
    // TODO: Implement receive logic
    // - Lease messages from pending queue
    // - Move to in-flight with visibility timeout
    // - Return leased messages
    // - Handle FIFO group locking
    const { queueName, leaseId, visibilityTimeoutMs, nowMs } = command;

    const queueMessages = this.pendingMessages.get(queueName);
    if (!queueMessages || queueMessages.size === 0) {
      return { messages: [], leaseIds: [] };
    }

    // Simple implementation: lease first message
    const [[messageId, message]] = queueMessages.entries();
    queueMessages.delete(messageId);

    if (!this.inflightLeases.has(queueName)) {
      this.inflightLeases.set(queueName, new Map());
    }

    const queueLeases = this.inflightLeases.get(queueName)!;
    queueLeases.set(leaseId, {
      message,
      expiresAt: nowMs + visibilityTimeoutMs,
    });

    return {
      messages: [message],
      leaseIds: [leaseId],
    };
  }

  private async applyDelete(command: QueueDeleteCommand, entry: RaftLogEntry<QueueCommand>): Promise<QueueDeleteResult> {
    // TODO: Implement delete logic
    // - Remove message from in-flight
    // - Clear FIFO group lock if applicable
    const { queueName, leaseId } = command;

    const queueLeases = this.inflightLeases.get(queueName);
    if (queueLeases) {
      queueLeases.delete(leaseId);
    }

    return { success: true };
  }

  private async applyVisibility(command: QueueVisibilityCommand, entry: RaftLogEntry<QueueCommand>): Promise<QueueVisibilityResult> {
    // TODO: Implement visibility timeout change
    // - Update lease expiration time
    const { queueName, leaseId, newVisibilityTimeoutMs, nowMs } = command;

    const queueLeases = this.inflightLeases.get(queueName);
    if (queueLeases) {
      const lease = queueLeases.get(leaseId);
      if (lease) {
        lease.expiresAt = nowMs + newVisibilityTimeoutMs;
      }
    }

    return { success: true };
  }

  /**
   * Export snapshot for Raft log compaction.
   * TODO: Implement full state export including pending/inflight messages.
   */
  protected exportUserState(): any {
    return {
      pendingMessages: Array.from(this.pendingMessages.entries()).map(([queueName, messages]) => [
        queueName,
        Array.from(messages.entries()),
      ]),
      inflightLeases: Array.from(this.inflightLeases.entries()).map(([queueName, leases]) => [
        queueName,
        Array.from(leases.entries()),
      ]),
    };
  }

  /**
   * Import snapshot after recovery or leader change.
   * TODO: Implement full state import.
   */
  protected importUserState(state: any): void {
    this.pendingMessages.clear();
    this.inflightLeases.clear();

    if (state.pendingMessages) {
      for (const [queueName, messages] of state.pendingMessages) {
        this.pendingMessages.set(queueName, new Map(messages));
      }
    }

    if (state.inflightLeases) {
      for (const [queueName, leases] of state.inflightLeases) {
        this.inflightLeases.set(queueName, new Map(leases));
      }
    }
  }
}
