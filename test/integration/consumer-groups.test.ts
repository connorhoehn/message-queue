// Integration tests for consumer group HTTP API

import request from 'supertest';
import { createApp } from '../../src/server/app.js';
import { QueueService } from '../../src/services/QueueService.js';

describe('Consumer Group HTTP API Integration Tests', () => {
  let queueService: QueueService;
  let app: Express.Application;

  beforeEach(() => {
    queueService = new QueueService();
    app = createApp(queueService, { insecure: true });
  });

  test('should complete full consumer group lifecycle: join -> heartbeat -> commit -> leave', async () => {
    const groupId = 'test-group';
    const consumerId = 'consumer-1';

    // Join group
    const joinResponse = await request(app)
      .post(`/api/v1/consumer-groups/${groupId}/join`)
      .send({
        consumer_id: consumerId,
        strategy: 'range',
      })
      .expect(200);

    expect(joinResponse.body.assignments).toBeDefined();
    expect(joinResponse.body.assignments.length).toBeGreaterThan(0);

    // Heartbeat
    const heartbeatResponse = await request(app)
      .post(`/api/v1/consumer-groups/${groupId}/heartbeat`)
      .send({ consumer_id: consumerId })
      .expect(200);

    expect(heartbeatResponse.body.alive).toBe(true);

    // Commit offset
    await request(app)
      .post(`/api/v1/consumer-groups/${groupId}/offsets`)
      .send({
        partition: 0,
        offset: 100,
      })
      .expect(200);

    // Fetch offsets
    const offsetsResponse = await request(app)
      .get(`/api/v1/consumer-groups/${groupId}/offsets`)
      .expect(200);

    expect(offsetsResponse.body.offsets['0']).toBe(100);

    // Leave group
    await request(app)
      .post(`/api/v1/consumer-groups/${groupId}/leave`)
      .send({ consumer_id: consumerId })
      .expect(200);
  });

  test('should trigger rebalance when multiple consumers join', async () => {
    const groupId = 'multi-consumer-group';

    // First consumer joins
    const join1Response = await request(app)
      .post(`/api/v1/consumer-groups/${groupId}/join`)
      .send({
        consumer_id: 'consumer-1',
        strategy: 'range',
      })
      .expect(200);

    const partitions1 = join1Response.body.assignments.find(
      (a: { consumer_id: string }) => a.consumer_id === 'consumer-1'
    ).partitions.length;

    // Second consumer joins (triggers rebalance)
    const join2Response = await request(app)
      .post(`/api/v1/consumer-groups/${groupId}/join`)
      .send({
        consumer_id: 'consumer-2',
        strategy: 'range',
      })
      .expect(200);

    expect(join2Response.body.assignments).toHaveLength(2);

    const partitions2a = join2Response.body.assignments.find(
      (a: { consumer_id: string }) => a.consumer_id === 'consumer-1'
    ).partitions.length;
    const partitions2b = join2Response.body.assignments.find(
      (a: { consumer_id: string }) => a.consumer_id === 'consumer-2'
    ).partitions.length;

    // Partitions should be redistributed
    expect(partitions1).toBeGreaterThan(partitions2a);
    expect(partitions2a + partitions2b).toBe(10); // Total partitions
  });

  test('should persist and fetch offsets after consumer restart', async () => {
    const groupId = 'restart-group';
    const consumerId = 'consumer-restart';

    // Join and commit offsets
    await request(app)
      .post(`/api/v1/consumer-groups/${groupId}/join`)
      .send({ consumer_id: consumerId, strategy: 'range' })
      .expect(200);

    await request(app)
      .post(`/api/v1/consumer-groups/${groupId}/offsets`)
      .send({ partition: 0, offset: 250 })
      .expect(200);

    await request(app)
      .post(`/api/v1/consumer-groups/${groupId}/offsets`)
      .send({ partition: 1, offset: 500 })
      .expect(200);

    // Leave group (simulating shutdown)
    await request(app)
      .post(`/api/v1/consumer-groups/${groupId}/leave`)
      .send({ consumer_id: consumerId })
      .expect(200);

    // Fetch offsets after "restart" (offsets should persist)
    const offsetsResponse = await request(app)
      .get(`/api/v1/consumer-groups/${groupId}/offsets`)
      .expect(200);

    expect(offsetsResponse.body.offsets['0']).toBe(250);
    expect(offsetsResponse.body.offsets['1']).toBe(500);
  });

  test('should get consumer group info', async () => {
    const groupId = 'info-group';

    await request(app)
      .post(`/api/v1/consumer-groups/${groupId}/join`)
      .send({ consumer_id: 'consumer-1', strategy: 'range' })
      .expect(200);

    await request(app)
      .post(`/api/v1/consumer-groups/${groupId}/join`)
      .send({ consumer_id: 'consumer-2', strategy: 'range' })
      .expect(200);

    const infoResponse = await request(app)
      .get(`/api/v1/consumer-groups/${groupId}`)
      .expect(200);

    expect(infoResponse.body.consumers).toHaveLength(2);
    expect(infoResponse.body.consumers).toContain('consumer-1');
    expect(infoResponse.body.consumers).toContain('consumer-2');
    expect(infoResponse.body.assignments).toHaveLength(2);
  });

  test('should use round-robin assignment strategy', async () => {
    const groupId = 'round-robin-group';

    await request(app)
      .post(`/api/v1/consumer-groups/${groupId}/join`)
      .send({ consumer_id: 'consumer-1', strategy: 'round-robin' })
      .expect(200);

    const joinResponse = await request(app)
      .post(`/api/v1/consumer-groups/${groupId}/join`)
      .send({ consumer_id: 'consumer-2', strategy: 'round-robin' })
      .expect(200);

    const partitions1 = joinResponse.body.assignments.find(
      (a: { consumer_id: string }) => a.consumer_id === 'consumer-1'
    ).partitions.length;
    const partitions2 = joinResponse.body.assignments.find(
      (a: { consumer_id: string }) => a.consumer_id === 'consumer-2'
    ).partitions.length;

    // Round-robin should distribute evenly
    expect(Math.abs(partitions1 - partitions2)).toBeLessThanOrEqual(1);
  });

  test('should reject heartbeat from unknown consumer', async () => {
    const groupId = 'unknown-consumer-group';

    const heartbeatResponse = await request(app)
      .post(`/api/v1/consumer-groups/${groupId}/heartbeat`)
      .send({ consumer_id: 'unknown-consumer' })
      .expect(200);

    expect(heartbeatResponse.body.alive).toBe(false);
  });
});
