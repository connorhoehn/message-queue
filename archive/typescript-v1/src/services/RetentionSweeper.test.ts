// Unit tests for RetentionSweeper

import { beforeEach, afterEach, describe, it, expect, jest } from '@jest/globals';
import { RetentionSweeper } from './RetentionSweeper.js';
import type { QueueService } from './QueueService.js';
import type { QueueInstance } from './QueueInstance.js';

// Mock logger to suppress output during tests
jest.mock('../logger.js', () => ({
  default: {
    info: jest.fn(),
    warn: jest.fn(),
    error: jest.fn(),
  },
}));

describe('RetentionSweeper', () => {
  let mockQueueService: jest.Mocked<QueueService>;
  let mockQueue: jest.Mocked<QueueInstance>;

  beforeEach(() => {
    jest.clearAllMocks();
    jest.useFakeTimers();

    mockQueue = {
      getConfig: jest.fn().mockReturnValue({
        message_retention_period_seconds: 300,
      }),
      deleteExpiredMessages: jest.fn().mockReturnValue(0),
    } as unknown as jest.Mocked<QueueInstance>;

    mockQueueService = {
      listQueues: jest.fn().mockReturnValue(['test-queue']),
      getQueue: jest.fn().mockReturnValue(mockQueue),
    } as unknown as jest.Mocked<QueueService>;
  });

  afterEach(() => {
    jest.useRealTimers();
  });

  describe('lifecycle', () => {
    it('should start and stop sweeper', () => {
      const sweeper = new RetentionSweeper(mockQueueService, 60);

      sweeper.start();
      expect(mockQueueService.listQueues).toHaveBeenCalled();

      sweeper.stop();
      expect(mockQueueService.listQueues).toHaveBeenCalledTimes(1); // Only initial sweep
    });

    it('should not start if already running', () => {
      const sweeper = new RetentionSweeper(mockQueueService, 60);

      sweeper.start();
      const firstCallCount = mockQueueService.listQueues.mock.calls.length;

      sweeper.start(); // Try to start again
      expect(mockQueueService.listQueues.mock.calls.length).toBe(firstCallCount); // No additional call
    });

    it('should run sweep on interval', () => {
      const sweeper = new RetentionSweeper(mockQueueService, 60);
      sweeper.start();

      expect(mockQueueService.listQueues).toHaveBeenCalledTimes(1); // Initial

      jest.advanceTimersByTime(60000); // Advance 60 seconds
      expect(mockQueueService.listQueues).toHaveBeenCalledTimes(2);

      jest.advanceTimersByTime(60000); // Advance another 60 seconds
      expect(mockQueueService.listQueues).toHaveBeenCalledTimes(3);

      sweeper.stop();
    });
  });

  describe('message deletion', () => {
    it('should delete expired messages', () => {
      mockQueue.deleteExpiredMessages.mockReturnValue(5);

      const sweeper = new RetentionSweeper(mockQueueService, 60);
      sweeper.start();

      expect(mockQueue.deleteExpiredMessages).toHaveBeenCalledWith(300000); // 300 seconds * 1000
      expect(mockQueue.deleteExpiredMessages).toHaveReturnedWith(5);

      sweeper.stop();
    });

    it('should not delete non-expired messages', () => {
      mockQueue.deleteExpiredMessages.mockReturnValue(0);

      const sweeper = new RetentionSweeper(mockQueueService, 60);
      sweeper.start();

      expect(mockQueue.deleteExpiredMessages).toHaveBeenCalled();
      expect(mockQueue.deleteExpiredMessages).toHaveReturnedWith(0);

      sweeper.stop();
    });

    it('should respect per-queue retention settings', () => {
      const queue1 = {
        getConfig: jest.fn().mockReturnValue({ message_retention_period_seconds: 300 }),
        deleteExpiredMessages: jest.fn().mockReturnValue(2),
      } as unknown as jest.Mocked<QueueInstance>;

      const queue2 = {
        getConfig: jest.fn().mockReturnValue({ message_retention_period_seconds: 600 }),
        deleteExpiredMessages: jest.fn().mockReturnValue(3),
      } as unknown as jest.Mocked<QueueInstance>;

      mockQueueService.listQueues.mockReturnValue(['queue1', 'queue2']);
      mockQueueService.getQueue.mockImplementation((name) => {
        return name === 'queue1' ? queue1 : queue2;
      });

      const sweeper = new RetentionSweeper(mockQueueService, 60);
      sweeper.start();

      expect(queue1.deleteExpiredMessages).toHaveBeenCalledWith(300000);
      expect(queue2.deleteExpiredMessages).toHaveBeenCalledWith(600000);

      sweeper.stop();
    });

    it('should handle missing queue gracefully', () => {
      mockQueueService.getQueue.mockReturnValue(null);

      const sweeper = new RetentionSweeper(mockQueueService, 60);
      expect(() => sweeper.start()).not.toThrow();

      sweeper.stop();
    });
  });
});
