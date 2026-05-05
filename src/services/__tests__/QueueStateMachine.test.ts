// Unit tests for QueueStateMachine Raft state machine

import { QueueStateMachine } from '../QueueStateMachine.js';
import type { InternalMessage } from '../QueueInstance.js';

describe('QueueStateMachine', () => {
  let stateMachine: QueueStateMachine;

  beforeEach(() => {
    stateMachine = new QueueStateMachine();
  });

  describe('applySend (queue-send command)', () => {
    it('should add message to pending queue and return success', async () => {
      const message: InternalMessage = {
        message_id: 'msg-1',
        body: 'test message',
        attributes: {},
        system_attributes: {},
        md5_of_body: 'abc123',
        sent_timestamp: '2026-05-04T22:00:00Z',
        approximate_receive_count: 0,
      };

      const command = {
        type: 'queue-send' as const,
        queueName: 'test-queue',
        message,
      };

      const result = await (stateMachine as any).applyCommand(command, { index: 1, term: 1, command });

      expect(result.success).toBe(true);
      expect(result.messageId).toBe('msg-1');
    });

    it('should handle multiple messages to same queue', async () => {
      const messages = [
        { message_id: 'msg-1', body: 'first', attributes: {}, system_attributes: {}, md5_of_body: 'a1', sent_timestamp: '2026-05-04T22:00:00Z', approximate_receive_count: 0 },
        { message_id: 'msg-2', body: 'second', attributes: {}, system_attributes: {}, md5_of_body: 'a2', sent_timestamp: '2026-05-04T22:00:01Z', approximate_receive_count: 0 },
      ];

      for (const message of messages) {
        const result = await (stateMachine as any).applyCommand(
          { type: 'queue-send', queueName: 'test-queue', message },
          { index: 1, term: 1, command: { type: 'queue-send', queueName: 'test-queue', message } }
        );
        expect(result.success).toBe(true);
      }
    });
  });

  describe('applyReceive (queue-receive command)', () => {
    it('should lease message from pending to in-flight', async () => {
      const message: InternalMessage = {
        message_id: 'msg-1',
        body: 'test message',
        attributes: {},
        system_attributes: {},
        md5_of_body: 'abc123',
        sent_timestamp: '2026-05-04T22:00:00Z',
        approximate_receive_count: 0,
      };

      // Send message first
      await (stateMachine as any).applyCommand(
        { type: 'queue-send', queueName: 'test-queue', message },
        { index: 1, term: 1, command: { type: 'queue-send', queueName: 'test-queue', message } }
      );

      // Receive message
      const receiveCommand = {
        type: 'queue-receive' as const,
        queueName: 'test-queue',
        leaseId: 'lease-1',
        visibilityTimeoutMs: 30000,
        nowMs: Date.now(),
      };

      const result = await (stateMachine as any).applyCommand(receiveCommand, { index: 2, term: 1, command: receiveCommand });

      expect(result.messages.length).toBe(1);
      expect(result.messages[0].message_id).toBe('msg-1');
      expect(result.leaseIds.length).toBe(1);
      expect(result.leaseIds[0]).toBe('lease-1');
    });

    it('should return empty when no messages available', async () => {
      const receiveCommand = {
        type: 'queue-receive' as const,
        queueName: 'empty-queue',
        leaseId: 'lease-1',
        visibilityTimeoutMs: 30000,
        nowMs: Date.now(),
      };

      const result = await (stateMachine as any).applyCommand(receiveCommand, { index: 1, term: 1, command: receiveCommand });

      expect(result.messages.length).toBe(0);
      expect(result.leaseIds.length).toBe(0);
    });
  });

  describe('applyDelete (queue-delete command)', () => {
    it('should remove message from in-flight', async () => {
      const message: InternalMessage = {
        message_id: 'msg-1',
        body: 'test message',
        attributes: {},
        system_attributes: {},
        md5_of_body: 'abc123',
        sent_timestamp: '2026-05-04T22:00:00Z',
        approximate_receive_count: 0,
      };

      // Send and receive to get in-flight
      await (stateMachine as any).applyCommand(
        { type: 'queue-send', queueName: 'test-queue', message },
        { index: 1, term: 1, command: { type: 'queue-send', queueName: 'test-queue', message } }
      );

      await (stateMachine as any).applyCommand(
        { type: 'queue-receive', queueName: 'test-queue', leaseId: 'lease-1', visibilityTimeoutMs: 30000, nowMs: Date.now() },
        { index: 2, term: 1, command: { type: 'queue-receive', queueName: 'test-queue', leaseId: 'lease-1', visibilityTimeoutMs: 30000, nowMs: Date.now() } }
      );

      // Delete message
      const deleteCommand = {
        type: 'queue-delete' as const,
        queueName: 'test-queue',
        messageId: 'msg-1',
        leaseId: 'lease-1',
      };

      const result = await (stateMachine as any).applyCommand(deleteCommand, { index: 3, term: 1, command: deleteCommand });

      expect(result.success).toBe(true);
    });

    it('should succeed even if lease does not exist', async () => {
      const deleteCommand = {
        type: 'queue-delete' as const,
        queueName: 'test-queue',
        messageId: 'msg-nonexistent',
        leaseId: 'lease-nonexistent',
      };

      const result = await (stateMachine as any).applyCommand(deleteCommand, { index: 1, term: 1, command: deleteCommand });

      expect(result.success).toBe(true);
    });
  });

  describe('applyVisibility (queue-visibility command)', () => {
    it('should update lease expiration time', async () => {
      const message: InternalMessage = {
        message_id: 'msg-1',
        body: 'test message',
        attributes: {},
        system_attributes: {},
        md5_of_body: 'abc123',
        sent_timestamp: '2026-05-04T22:00:00Z',
        approximate_receive_count: 0,
      };

      const nowMs = Date.now();

      // Send and receive to get in-flight
      await (stateMachine as any).applyCommand(
        { type: 'queue-send', queueName: 'test-queue', message },
        { index: 1, term: 1, command: { type: 'queue-send', queueName: 'test-queue', message } }
      );

      await (stateMachine as any).applyCommand(
        { type: 'queue-receive', queueName: 'test-queue', leaseId: 'lease-1', visibilityTimeoutMs: 30000, nowMs },
        { index: 2, term: 1, command: { type: 'queue-receive', queueName: 'test-queue', leaseId: 'lease-1', visibilityTimeoutMs: 30000, nowMs } }
      );

      // Change visibility timeout
      const visibilityCommand = {
        type: 'queue-visibility' as const,
        queueName: 'test-queue',
        messageId: 'msg-1',
        leaseId: 'lease-1',
        newVisibilityTimeoutMs: 60000,
        nowMs: nowMs + 5000,
      };

      const result = await (stateMachine as any).applyCommand(visibilityCommand, { index: 3, term: 1, command: visibilityCommand });

      expect(result.success).toBe(true);
    });

    it('should succeed even if lease does not exist', async () => {
      const visibilityCommand = {
        type: 'queue-visibility' as const,
        queueName: 'test-queue',
        messageId: 'msg-nonexistent',
        leaseId: 'lease-nonexistent',
        newVisibilityTimeoutMs: 60000,
        nowMs: Date.now(),
      };

      const result = await (stateMachine as any).applyCommand(visibilityCommand, { index: 1, term: 1, command: visibilityCommand });

      expect(result.success).toBe(true);
    });
  });

  describe('snapshot export/import', () => {
    it('should round-trip state through snapshot export and import', async () => {
      const message1: InternalMessage = {
        message_id: 'msg-1',
        body: 'first message',
        attributes: {},
        system_attributes: {},
        md5_of_body: 'abc123',
        sent_timestamp: '2026-05-04T22:00:00Z',
        approximate_receive_count: 0,
      };

      const message2: InternalMessage = {
        message_id: 'msg-2',
        body: 'second message',
        attributes: {},
        system_attributes: {},
        md5_of_body: 'def456',
        sent_timestamp: '2026-05-04T22:00:01Z',
        approximate_receive_count: 0,
      };

      // Send two messages
      await (stateMachine as any).applyCommand(
        { type: 'queue-send', queueName: 'queue-1', message: message1 },
        { index: 1, term: 1, command: { type: 'queue-send', queueName: 'queue-1', message: message1 } }
      );

      await (stateMachine as any).applyCommand(
        { type: 'queue-send', queueName: 'queue-2', message: message2 },
        { index: 2, term: 1, command: { type: 'queue-send', queueName: 'queue-2', message: message2 } }
      );

      // Receive one to create in-flight lease
      await (stateMachine as any).applyCommand(
        { type: 'queue-receive', queueName: 'queue-1', leaseId: 'lease-1', visibilityTimeoutMs: 30000, nowMs: Date.now() },
        { index: 3, term: 1, command: { type: 'queue-receive', queueName: 'queue-1', leaseId: 'lease-1', visibilityTimeoutMs: 30000, nowMs: Date.now() } }
      );

      // Export snapshot
      const snapshot = (stateMachine as any).exportUserState();

      // Create new state machine and import
      const newStateMachine = new QueueStateMachine();
      (newStateMachine as any).importUserState(snapshot);

      // Verify state preserved
      const receiveResult = await (newStateMachine as any).applyCommand(
        { type: 'queue-receive', queueName: 'queue-2', leaseId: 'lease-2', visibilityTimeoutMs: 30000, nowMs: Date.now() },
        { index: 4, term: 1, command: { type: 'queue-receive', queueName: 'queue-2', leaseId: 'lease-2', visibilityTimeoutMs: 30000, nowMs: Date.now() } }
      );

      expect(receiveResult.messages.length).toBe(1);
      expect(receiveResult.messages[0].message_id).toBe('msg-2');
    });
  });

  describe('multi-queue isolation', () => {
    it('should isolate state per queue name', async () => {
      const message1: InternalMessage = {
        message_id: 'msg-1',
        body: 'queue A message',
        attributes: {},
        system_attributes: {},
        md5_of_body: 'abc123',
        sent_timestamp: '2026-05-04T22:00:00Z',
        approximate_receive_count: 0,
      };

      const message2: InternalMessage = {
        message_id: 'msg-2',
        body: 'queue B message',
        attributes: {},
        system_attributes: {},
        md5_of_body: 'def456',
        sent_timestamp: '2026-05-04T22:00:01Z',
        approximate_receive_count: 0,
      };

      // Send to different queues
      await (stateMachine as any).applyCommand(
        { type: 'queue-send', queueName: 'queue-a', message: message1 },
        { index: 1, term: 1, command: { type: 'queue-send', queueName: 'queue-a', message: message1 } }
      );

      await (stateMachine as any).applyCommand(
        { type: 'queue-send', queueName: 'queue-b', message: message2 },
        { index: 2, term: 1, command: { type: 'queue-send', queueName: 'queue-b', message: message2 } }
      );

      // Receive from queue-a should not affect queue-b
      const resultA = await (stateMachine as any).applyCommand(
        { type: 'queue-receive', queueName: 'queue-a', leaseId: 'lease-a', visibilityTimeoutMs: 30000, nowMs: Date.now() },
        { index: 3, term: 1, command: { type: 'queue-receive', queueName: 'queue-a', leaseId: 'lease-a', visibilityTimeoutMs: 30000, nowMs: Date.now() } }
      );

      const resultB = await (stateMachine as any).applyCommand(
        { type: 'queue-receive', queueName: 'queue-b', leaseId: 'lease-b', visibilityTimeoutMs: 30000, nowMs: Date.now() },
        { index: 4, term: 1, command: { type: 'queue-receive', queueName: 'queue-b', leaseId: 'lease-b', visibilityTimeoutMs: 30000, nowMs: Date.now() } }
      );

      expect(resultA.messages[0].message_id).toBe('msg-1');
      expect(resultB.messages[0].message_id).toBe('msg-2');
    });
  });

  describe('deterministic command application', () => {
    it('should produce same result for same command sequence', async () => {
      const message: InternalMessage = {
        message_id: 'msg-1',
        body: 'test message',
        attributes: {},
        system_attributes: {},
        md5_of_body: 'abc123',
        sent_timestamp: '2026-05-04T22:00:00Z',
        approximate_receive_count: 0,
      };

      // Run sequence on first state machine
      const sm1 = new QueueStateMachine();
      await (sm1 as any).applyCommand(
        { type: 'queue-send', queueName: 'test-queue', message },
        { index: 1, term: 1, command: { type: 'queue-send', queueName: 'test-queue', message } }
      );

      const result1 = await (sm1 as any).applyCommand(
        { type: 'queue-receive', queueName: 'test-queue', leaseId: 'lease-1', visibilityTimeoutMs: 30000, nowMs: 1000000 },
        { index: 2, term: 1, command: { type: 'queue-receive', queueName: 'test-queue', leaseId: 'lease-1', visibilityTimeoutMs: 30000, nowMs: 1000000 } }
      );

      // Run same sequence on second state machine
      const sm2 = new QueueStateMachine();
      await (sm2 as any).applyCommand(
        { type: 'queue-send', queueName: 'test-queue', message },
        { index: 1, term: 1, command: { type: 'queue-send', queueName: 'test-queue', message } }
      );

      const result2 = await (sm2 as any).applyCommand(
        { type: 'queue-receive', queueName: 'test-queue', leaseId: 'lease-1', visibilityTimeoutMs: 30000, nowMs: 1000000 },
        { index: 2, term: 1, command: { type: 'queue-receive', queueName: 'test-queue', leaseId: 'lease-1', visibilityTimeoutMs: 30000, nowMs: 1000000 } }
      );

      // Both should return same message
      expect(result1.messages[0].message_id).toBe(result2.messages[0].message_id);
      expect(result1.leaseIds[0]).toBe(result2.leaseIds[0]);
    });
  });
});
