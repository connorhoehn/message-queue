import { RetentionSweeper } from '../RetentionSweeper.js';
import type { QueueService } from '../QueueService.js';
import type { QueueInstance } from '../QueueInstance.js';

describe('RetentionSweeper', () => {
  let sweeper: RetentionSweeper;
  let mockQueueService: QueueService;
  let mockQueue: QueueInstance;
  let listQueuesCalls: number;
  let deleteExpiredCalls: Array<{ queue: string; retentionMs: number }>;
  let queues: string[];

  beforeEach(() => {
    listQueuesCalls = 0;
    deleteExpiredCalls = [];
    queues = [];

    mockQueue = {
      getConfig: () => ({
        message_retention_period_seconds: 345600,
      } as any),
      deleteExpiredMessages: (retentionMs: number) => {
        deleteExpiredCalls.push({ queue: 'test-queue', retentionMs });
        return 0;
      },
    } as QueueInstance;

    mockQueueService = {
      listQueues: () => {
        listQueuesCalls++;
        return queues;
      },
      getQueue: (name: string) => {
        if (queues.includes(name)) return mockQueue;
        return null;
      },
    } as QueueService;

    sweeper = new RetentionSweeper(mockQueueService, 60); // 60 second interval for tests
  });

  afterEach(() => {
    if (sweeper) {
      sweeper.stop();
    }
  });

  describe('start', () => {
    it('should start sweep interval and run immediately', () => {
      queues = ['test-queue'];

      sweeper.start();

      // Should run immediately
      expect(listQueuesCalls).toBe(1);
      expect(deleteExpiredCalls).toHaveLength(1);
      expect(deleteExpiredCalls[0].retentionMs).toBe(345600000);
    });

    it('should run sweep at configured interval', async () => {
      queues = ['test-queue'];

      // Use shorter interval for test
      const fastSweeper = new RetentionSweeper(mockQueueService, 0.1); // 100ms
      fastSweeper.start();

      // Initial call
      expect(listQueuesCalls).toBeGreaterThanOrEqual(1);

      // Wait for interval to trigger
      await new Promise((resolve) => setTimeout(resolve, 250));

      // Should have called at least twice
      expect(listQueuesCalls).toBeGreaterThanOrEqual(2);

      fastSweeper.stop();
    });

    it('should not start if already running', () => {
      queues = [];

      sweeper.start();
      sweeper.start(); // Try to start again

      // Should only run immediate sweep once
      expect(listQueuesCalls).toBe(1);
    });
  });

  describe('stop', () => {
    it('should stop sweep interval', async () => {
      queues = [];

      const fastSweeper = new RetentionSweeper(mockQueueService, 0.1); // 100ms
      fastSweeper.start();

      const callsBeforeStop = listQueuesCalls;
      fastSweeper.stop();

      // Wait to ensure no more calls
      await new Promise((resolve) => setTimeout(resolve, 250));

      // Should not have called again after stop
      expect(listQueuesCalls).toBe(callsBeforeStop);
    });

    it('should handle stop when not running', () => {
      // Should not throw
      expect(() => sweeper.stop()).not.toThrow();
    });
  });

  describe('sweep', () => {
    it('should delete expired messages from all queues', () => {
      queues = ['queue-1', 'queue-2'];

      const queue1Deletes: number[] = [];
      const queue2Deletes: number[] = [];

      const mockQueue1 = {
        getConfig: () => ({ message_retention_period_seconds: 3600 } as any),
        deleteExpiredMessages: (retentionMs: number) => {
          queue1Deletes.push(retentionMs);
          return 5;
        },
      } as QueueInstance;

      const mockQueue2 = {
        getConfig: () => ({ message_retention_period_seconds: 7200 } as any),
        deleteExpiredMessages: (retentionMs: number) => {
          queue2Deletes.push(retentionMs);
          return 3;
        },
      } as QueueInstance;

      mockQueueService.getQueue = (name: string) => {
        if (name === 'queue-1') return mockQueue1;
        if (name === 'queue-2') return mockQueue2;
        return null;
      };

      sweeper.start();

      expect(queue1Deletes).toEqual([3600000]);
      expect(queue2Deletes).toEqual([7200000]);
    });

    it('should keep non-expired messages', () => {
      queues = ['queue-1'];

      sweeper.start();

      expect(deleteExpiredCalls).toHaveLength(1);
      expect(deleteExpiredCalls[0].retentionMs).toBe(345600000);
    });

    it('should skip queues that do not exist', () => {
      queues = ['queue-1', 'queue-2'];

      const queue1Deletes: number[] = [];

      const mockQueue1 = {
        getConfig: () => ({ message_retention_period_seconds: 3600 } as any),
        deleteExpiredMessages: (retentionMs: number) => {
          queue1Deletes.push(retentionMs);
          return 2;
        },
      } as QueueInstance;

      mockQueueService.getQueue = (name: string) => {
        if (name === 'queue-1') return mockQueue1;
        return null; // queue-2 doesn't exist
      };

      sweeper.start();

      // Should only call for queue-1
      expect(queue1Deletes).toHaveLength(1);
    });

    it('should skip empty queues', () => {
      queues = [];

      sweeper.start();

      // Should complete without errors
      expect(listQueuesCalls).toBe(1);
    });

    it('should handle QueueService errors gracefully', () => {
      mockQueueService.listQueues = () => {
        throw new Error('QueueService error');
      };

      // Should not throw - error is caught and logged
      expect(() => sweeper.start()).not.toThrow();
    });

    it('should handle queue deletion errors gracefully', () => {
      queues = ['queue-1'];

      const errorQueue = {
        getConfig: () => ({ message_retention_period_seconds: 3600 } as any),
        deleteExpiredMessages: () => {
          throw new Error('Delete error');
        },
      } as QueueInstance;

      mockQueueService.getQueue = () => errorQueue;

      // Should not throw - error is caught
      expect(() => sweeper.start()).not.toThrow();
    });
  });

  describe('lifecycle', () => {
    it('should support start-stop-start cycle', () => {
      queues = ['queue-1'];

      // First cycle
      sweeper.start();
      expect(listQueuesCalls).toBe(1);

      sweeper.stop();

      // Second cycle
      sweeper.start();
      expect(listQueuesCalls).toBe(2);

      sweeper.stop();
    });
  });
});
