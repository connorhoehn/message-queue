// P4.3 integration test — send a message carrying `event_name` /
// `schema_version`, force it through the DLQ pathway, and verify the
// resulting DlqRecord surfaces the origin event-catalog declaration.
//
// This is the contract the event-catalog DLQ browser relies on to
// render the schema next to the payload.

import { QueueService } from '../../src/services/QueueService.js';

describe('DLQ entries carry event_declaration (P4.3)', () => {
  let queueService: QueueService;
  const mainQueueName = 'evt-decl-main';
  const dlqName = 'evt-decl-dlq';

  beforeEach(async () => {
    queueService = new QueueService();

    await queueService.createQueue({
      queue_name: dlqName,
      configuration: {},
    });

    await queueService.createQueue({
      queue_name: mainQueueName,
      configuration: {
        redrive_policy: {
          dead_letter_target_arn: `arn:message-queue:queue:${dlqName}`,
          max_receive_count: 2,
        },
      },
    });
  });

  afterEach(async () => {
    await queueService.deleteQueue({ queue_name: mainQueueName });
    await queueService.deleteQueue({ queue_name: dlqName });
  });

  async function forceMessageToDLQ(messageId: string): Promise<void> {
    // Two receives without delete, each with a short visibility timeout,
    // then a third receive to trip the redrive_policy max_receive_count.
    const r1 = await queueService.receiveMessage({
      queue_name: mainQueueName,
      max_number_of_messages: 1,
      visibility_timeout: 1,
    });
    expect(r1.messages[0]?.message_id).toBe(messageId);
    await new Promise((r) => setTimeout(r, 1100));

    const r2 = await queueService.receiveMessage({
      queue_name: mainQueueName,
      max_number_of_messages: 1,
      visibility_timeout: 1,
    });
    expect(r2.messages[0]?.message_id).toBe(messageId);
    await new Promise((r) => setTimeout(r, 1100));

    await queueService.receiveMessage({
      queue_name: mainQueueName,
      max_number_of_messages: 1,
      visibility_timeout: 1,
    });
  }

  it('surfaces event_name + schema_version on the DLQ record', async () => {
    const send = await queueService.sendMessage({
      queue_name: mainQueueName,
      message_body: '{"userId":"u-1"}',
      event_name: 'user.created',
      schema_version: 3,
    });
    await forceMessageToDLQ(send.message_id);

    const records = await queueService.listDlqRecords(dlqName);
    expect(records).toHaveLength(1);
    expect(records[0].messageId).toBe(send.message_id);
    expect(records[0].eventDeclaration).toEqual({
      name: 'user.created',
      version: 3,
    });
  });

  it('surfaces event_name alone when schema_version is omitted', async () => {
    const send = await queueService.sendMessage({
      queue_name: mainQueueName,
      message_body: '{"orderId":"o-1"}',
      event_name: 'order.placed',
    });
    await forceMessageToDLQ(send.message_id);

    const records = await queueService.listDlqRecords(dlqName);
    expect(records).toHaveLength(1);
    expect(records[0].eventDeclaration).toEqual({ name: 'order.placed' });
    expect(records[0].eventDeclaration?.version).toBeUndefined();
  });

  it('omits event_declaration when the producer did not send catalog context', async () => {
    const send = await queueService.sendMessage({
      queue_name: mainQueueName,
      message_body: '{"raw":"data"}',
    });
    await forceMessageToDLQ(send.message_id);

    const records = await queueService.listDlqRecords(dlqName);
    expect(records).toHaveLength(1);
    expect(records[0].eventDeclaration).toBeUndefined();
  });

  it('propagates event_declaration via batch send', async () => {
    const batch = await queueService.sendMessageBatch({
      queue_name: mainQueueName,
      entries: [
        {
          id: 'b1',
          message_body: '{"a":1}',
          event_name: 'invoice.issued',
          schema_version: 2,
        },
      ],
    });
    const messageId = batch.successful[0].message_id;
    await forceMessageToDLQ(messageId);

    const records = await queueService.listDlqRecords(dlqName);
    expect(records).toHaveLength(1);
    expect(records[0].eventDeclaration).toEqual({
      name: 'invoice.issued',
      version: 2,
    });
  });
});
