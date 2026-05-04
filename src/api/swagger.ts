// OpenAPI 3.0 specification for message queue API

import swaggerJsdoc from 'swagger-jsdoc';

const options: swaggerJsdoc.Options = {
  definition: {
    openapi: '3.0.0',
    info: {
      title: 'Message Queue API',
      version: '0.1.0',
      description: 'SQS-compatible message queue service with distributed-core backend',
      contact: {
        name: 'Connor Hoehn',
      },
    },
    servers: [
      {
        url: '/api/v1',
        description: 'API v1',
      },
    ],
    components: {
      schemas: {
        Queue: {
          type: 'object',
          properties: {
            queue_url: {
              type: 'string',
              description: 'Queue URL',
              example: '/queues/my-queue',
            },
            queue_arn: {
              type: 'string',
              description: 'Queue ARN',
              example: 'arn:message-queue:queue:my-queue',
            },
          },
        },
        QueueAttributes: {
          type: 'object',
          properties: {
            visibility_timeout_seconds: {
              type: 'integer',
              description: 'Visibility timeout in seconds',
              default: 30,
            },
            message_retention_period_seconds: {
              type: 'integer',
              description: 'Message retention period in seconds',
              default: 345600,
            },
            max_message_size_bytes: {
              type: 'integer',
              description: 'Maximum message size in bytes',
              default: 262144,
            },
            delay_seconds: {
              type: 'integer',
              description: 'Default delay for messages in seconds',
              default: 0,
            },
            fifo_queue: {
              type: 'boolean',
              description: 'Whether this is a FIFO queue',
              default: false,
            },
          },
        },
        Message: {
          type: 'object',
          properties: {
            message_id: {
              type: 'string',
              description: 'Unique message ID',
            },
            receipt_handle: {
              type: 'string',
              description: 'Receipt handle for deleting the message',
            },
            body: {
              type: 'string',
              description: 'Message body',
            },
            attributes: {
              type: 'object',
              additionalProperties: {
                type: 'string',
              },
              description: 'System attributes',
            },
            message_attributes: {
              type: 'object',
              description: 'User-defined message attributes',
            },
            sent_timestamp: {
              type: 'number',
              description: 'Unix timestamp when message was sent',
            },
          },
        },
        Error: {
          type: 'object',
          properties: {
            error: {
              type: 'string',
              description: 'Error message',
            },
          },
        },
      },
    },
    paths: {
      '/queues': {
        get: {
          summary: 'List queues',
          description: 'Returns a list of all queues, optionally filtered by prefix',
          parameters: [
            {
              name: 'prefix',
              in: 'query',
              description: 'Filter queues by name prefix',
              required: false,
              schema: {
                type: 'string',
              },
            },
          ],
          responses: {
            '200': {
              description: 'List of queues',
              content: {
                'application/json': {
                  schema: {
                    type: 'object',
                    properties: {
                      queues: {
                        type: 'array',
                        items: {
                          type: 'string',
                        },
                      },
                    },
                  },
                },
              },
            },
          },
        },
        post: {
          summary: 'Create queue',
          description: 'Creates a new queue with the specified configuration',
          requestBody: {
            required: true,
            content: {
              'application/json': {
                schema: {
                  type: 'object',
                  required: ['queue_name'],
                  properties: {
                    queue_name: {
                      type: 'string',
                      description: 'Name of the queue (must end with .fifo for FIFO queues)',
                    },
                    configuration: {
                      $ref: '#/components/schemas/QueueAttributes',
                    },
                  },
                },
              },
            },
          },
          responses: {
            '201': {
              description: 'Queue created',
              content: {
                'application/json': {
                  schema: {
                    $ref: '#/components/schemas/Queue',
                  },
                },
              },
            },
            '400': {
              description: 'Invalid request',
              content: {
                'application/json': {
                  schema: {
                    $ref: '#/components/schemas/Error',
                  },
                },
              },
            },
          },
        },
      },
      '/queues/{queueName}': {
        delete: {
          summary: 'Delete queue',
          description: 'Deletes a queue and all its messages',
          parameters: [
            {
              name: 'queueName',
              in: 'path',
              required: true,
              description: 'Name of the queue',
              schema: {
                type: 'string',
              },
            },
          ],
          responses: {
            '200': {
              description: 'Queue deleted',
              content: {
                'application/json': {
                  schema: {
                    type: 'object',
                    properties: {
                      success: {
                        type: 'boolean',
                      },
                    },
                  },
                },
              },
            },
            '404': {
              description: 'Queue not found',
              content: {
                'application/json': {
                  schema: {
                    $ref: '#/components/schemas/Error',
                  },
                },
              },
            },
          },
        },
      },
      '/queues/{queueName}/attributes': {
        get: {
          summary: 'Get queue attributes',
          description: 'Returns attributes for the specified queue',
          parameters: [
            {
              name: 'queueName',
              in: 'path',
              required: true,
              description: 'Name of the queue',
              schema: {
                type: 'string',
              },
            },
            {
              name: 'attributes',
              in: 'query',
              required: false,
              description: 'Specific attributes to retrieve (comma-separated)',
              schema: {
                type: 'string',
              },
            },
          ],
          responses: {
            '200': {
              description: 'Queue attributes',
              content: {
                'application/json': {
                  schema: {
                    type: 'object',
                    properties: {
                      attributes: {
                        $ref: '#/components/schemas/QueueAttributes',
                      },
                    },
                  },
                },
              },
            },
          },
        },
        patch: {
          summary: 'Set queue attributes',
          description: 'Updates attributes for the specified queue',
          parameters: [
            {
              name: 'queueName',
              in: 'path',
              required: true,
              description: 'Name of the queue',
              schema: {
                type: 'string',
              },
            },
          ],
          requestBody: {
            required: true,
            content: {
              'application/json': {
                schema: {
                  $ref: '#/components/schemas/QueueAttributes',
                },
              },
            },
          },
          responses: {
            '200': {
              description: 'Attributes updated',
              content: {
                'application/json': {
                  schema: {
                    type: 'object',
                    properties: {
                      success: {
                        type: 'boolean',
                      },
                    },
                  },
                },
              },
            },
          },
        },
      },
      '/queues/{queueName}/messages': {
        get: {
          summary: 'Receive messages',
          description: 'Receives one or more messages from the queue',
          parameters: [
            {
              name: 'queueName',
              in: 'path',
              required: true,
              description: 'Name of the queue',
              schema: {
                type: 'string',
              },
            },
            {
              name: 'max_messages',
              in: 'query',
              description: 'Maximum number of messages to receive (1-10)',
              schema: {
                type: 'integer',
                minimum: 1,
                maximum: 10,
                default: 1,
              },
            },
            {
              name: 'visibility_timeout',
              in: 'query',
              description: 'Visibility timeout in seconds',
              schema: {
                type: 'integer',
              },
            },
            {
              name: 'wait_time_seconds',
              in: 'query',
              description: 'Long poll wait time in seconds',
              schema: {
                type: 'integer',
                minimum: 0,
                maximum: 20,
                default: 0,
              },
            },
          ],
          responses: {
            '200': {
              description: 'Messages received',
              content: {
                'application/json': {
                  schema: {
                    type: 'object',
                    properties: {
                      messages: {
                        type: 'array',
                        items: {
                          $ref: '#/components/schemas/Message',
                        },
                      },
                    },
                  },
                },
              },
            },
          },
        },
        post: {
          summary: 'Send message',
          description: 'Sends a message to the queue',
          parameters: [
            {
              name: 'queueName',
              in: 'path',
              required: true,
              description: 'Name of the queue',
              schema: {
                type: 'string',
              },
            },
          ],
          requestBody: {
            required: true,
            content: {
              'application/json': {
                schema: {
                  type: 'object',
                  required: ['message_body'],
                  properties: {
                    message_body: {
                      type: 'string',
                      description: 'Message content',
                    },
                    delay_seconds: {
                      type: 'integer',
                      description: 'Delay before message is available',
                      minimum: 0,
                      maximum: 900,
                    },
                    message_attributes: {
                      type: 'object',
                      description: 'User-defined message attributes',
                    },
                    message_group_id: {
                      type: 'string',
                      description: 'Message group ID (FIFO only)',
                    },
                    message_deduplication_id: {
                      type: 'string',
                      description: 'Message deduplication ID (FIFO only)',
                    },
                  },
                },
              },
            },
          },
          responses: {
            '201': {
              description: 'Message sent',
              content: {
                'application/json': {
                  schema: {
                    type: 'object',
                    properties: {
                      message_id: {
                        type: 'string',
                      },
                      md5_of_message_body: {
                        type: 'string',
                      },
                      sequence_number: {
                        type: 'string',
                        description: 'Sequence number (FIFO only)',
                      },
                    },
                  },
                },
              },
            },
          },
        },
      },
      '/queues/{queueName}/messages/{receiptHandle}': {
        delete: {
          summary: 'Delete message',
          description: 'Deletes a message from the queue',
          parameters: [
            {
              name: 'queueName',
              in: 'path',
              required: true,
              description: 'Name of the queue',
              schema: {
                type: 'string',
              },
            },
            {
              name: 'receiptHandle',
              in: 'path',
              required: true,
              description: 'Receipt handle from receive operation',
              schema: {
                type: 'string',
              },
            },
          ],
          responses: {
            '200': {
              description: 'Message deleted',
              content: {
                'application/json': {
                  schema: {
                    type: 'object',
                    properties: {
                      success: {
                        type: 'boolean',
                      },
                    },
                  },
                },
              },
            },
          },
        },
        patch: {
          summary: 'Change message visibility',
          description: 'Changes the visibility timeout of a message',
          parameters: [
            {
              name: 'queueName',
              in: 'path',
              required: true,
              description: 'Name of the queue',
              schema: {
                type: 'string',
              },
            },
            {
              name: 'receiptHandle',
              in: 'path',
              required: true,
              description: 'Receipt handle from receive operation',
              schema: {
                type: 'string',
              },
            },
          ],
          requestBody: {
            required: true,
            content: {
              'application/json': {
                schema: {
                  type: 'object',
                  required: ['visibility_timeout_seconds'],
                  properties: {
                    visibility_timeout_seconds: {
                      type: 'integer',
                      minimum: 0,
                      maximum: 43200,
                    },
                  },
                },
              },
            },
          },
          responses: {
            '200': {
              description: 'Visibility timeout changed',
              content: {
                'application/json': {
                  schema: {
                    type: 'object',
                    properties: {
                      success: {
                        type: 'boolean',
                      },
                    },
                  },
                },
              },
            },
          },
        },
      },
      '/queues/{queueName}/purge': {
        post: {
          summary: 'Purge queue',
          description: 'Deletes all messages from the queue',
          parameters: [
            {
              name: 'queueName',
              in: 'path',
              required: true,
              description: 'Name of the queue',
              schema: {
                type: 'string',
              },
            },
          ],
          responses: {
            '200': {
              description: 'Queue purged',
              content: {
                'application/json': {
                  schema: {
                    type: 'object',
                    properties: {
                      success: {
                        type: 'boolean',
                      },
                    },
                  },
                },
              },
            },
            '400': {
              description: 'Purge cooldown active (60 seconds between purges)',
              content: {
                'application/json': {
                  schema: {
                    $ref: '#/components/schemas/Error',
                  },
                },
              },
            },
          },
        },
      },
      '/consumer-groups/{groupId}/join': {
        post: {
          summary: 'Join consumer group',
          description: 'Joins a consumer group and receives partition assignments',
          parameters: [
            {
              name: 'groupId',
              in: 'path',
              required: true,
              description: 'Consumer group ID',
              schema: {
                type: 'string',
              },
            },
          ],
          requestBody: {
            required: true,
            content: {
              'application/json': {
                schema: {
                  type: 'object',
                  required: ['consumer_id'],
                  properties: {
                    consumer_id: {
                      type: 'string',
                    },
                    strategy: {
                      type: 'string',
                      enum: ['range', 'round-robin'],
                      default: 'range',
                    },
                  },
                },
              },
            },
          },
          responses: {
            '200': {
              description: 'Joined consumer group',
              content: {
                'application/json': {
                  schema: {
                    type: 'object',
                    properties: {
                      member_id: {
                        type: 'string',
                      },
                      assignments: {
                        type: 'array',
                        items: {
                          type: 'object',
                          properties: {
                            partition_id: {
                              type: 'string',
                            },
                          },
                        },
                      },
                    },
                  },
                },
              },
            },
          },
        },
      },
      '/consumer-groups/{groupId}/heartbeat': {
        post: {
          summary: 'Consumer heartbeat',
          description: 'Sends a heartbeat to maintain consumer group membership',
          parameters: [
            {
              name: 'groupId',
              in: 'path',
              required: true,
              description: 'Consumer group ID',
              schema: {
                type: 'string',
              },
            },
          ],
          requestBody: {
            required: true,
            content: {
              'application/json': {
                schema: {
                  type: 'object',
                  required: ['consumer_id'],
                  properties: {
                    consumer_id: {
                      type: 'string',
                    },
                  },
                },
              },
            },
          },
          responses: {
            '200': {
              description: 'Heartbeat recorded',
              content: {
                'application/json': {
                  schema: {
                    type: 'object',
                    properties: {
                      success: {
                        type: 'boolean',
                      },
                    },
                  },
                },
              },
            },
          },
        },
      },
      '/queues/{queueName}/schema': {
        get: {
          summary: 'Get queue schema',
          description: 'Returns the JSON Schema configured for message validation',
          parameters: [
            {
              name: 'queueName',
              in: 'path',
              required: true,
              description: 'Name of the queue',
              schema: {
                type: 'string',
              },
            },
          ],
          responses: {
            '200': {
              description: 'Queue schema',
              content: {
                'application/json': {
                  schema: {
                    type: 'object',
                    properties: {
                      schema: {
                        type: 'object',
                        description: 'JSON Schema object',
                      },
                    },
                  },
                },
              },
            },
            '404': {
              description: 'Schema not configured',
              content: {
                'application/json': {
                  schema: {
                    $ref: '#/components/schemas/Error',
                  },
                },
              },
            },
          },
        },
        put: {
          summary: 'Set queue schema',
          description: 'Configures JSON Schema validation for message bodies',
          parameters: [
            {
              name: 'queueName',
              in: 'path',
              required: true,
              description: 'Name of the queue',
              schema: {
                type: 'string',
              },
            },
          ],
          requestBody: {
            required: true,
            content: {
              'application/json': {
                schema: {
                  type: 'object',
                  description: 'JSON Schema for message validation',
                  example: {
                    type: 'object',
                    properties: {
                      username: { type: 'string' },
                      age: { type: 'number' },
                    },
                    required: ['username'],
                  },
                },
              },
            },
          },
          responses: {
            '200': {
              description: 'Schema configured',
              content: {
                'application/json': {
                  schema: {
                    type: 'object',
                    properties: {
                      success: {
                        type: 'boolean',
                      },
                    },
                  },
                },
              },
            },
          },
        },
        delete: {
          summary: 'Clear queue schema',
          description: 'Removes JSON Schema validation from the queue',
          parameters: [
            {
              name: 'queueName',
              in: 'path',
              required: true,
              description: 'Name of the queue',
              schema: {
                type: 'string',
              },
            },
          ],
          responses: {
            '200': {
              description: 'Schema cleared',
              content: {
                'application/json': {
                  schema: {
                    type: 'object',
                    properties: {
                      success: {
                        type: 'boolean',
                      },
                    },
                  },
                },
              },
            },
          },
        },
      },
      '/admin/audit-log': {
        get: {
          summary: 'Get audit log',
          description: 'Returns paginated audit log entries for admin operations',
          parameters: [
            {
              name: 'limit',
              in: 'query',
              description: 'Number of entries to return',
              schema: {
                type: 'integer',
                default: 100,
                minimum: 1,
                maximum: 1000,
              },
            },
            {
              name: 'offset',
              in: 'query',
              description: 'Number of entries to skip',
              schema: {
                type: 'integer',
                default: 0,
                minimum: 0,
              },
            },
          ],
          responses: {
            '200': {
              description: 'Audit log entries',
              content: {
                'application/json': {
                  schema: {
                    type: 'object',
                    properties: {
                      entries: {
                        type: 'array',
                        items: {
                          type: 'object',
                          properties: {
                            timestamp: {
                              type: 'string',
                              format: 'date-time',
                            },
                            client_id: {
                              type: 'string',
                            },
                            operation: {
                              type: 'string',
                              example: 'queue.create',
                            },
                            target_resource: {
                              type: 'string',
                            },
                            old_value: {
                              type: 'object',
                            },
                            new_value: {
                              type: 'object',
                            },
                          },
                        },
                      },
                      total: {
                        type: 'integer',
                      },
                      limit: {
                        type: 'integer',
                      },
                      offset: {
                        type: 'integer',
                      },
                    },
                  },
                },
              },
            },
          },
        },
      },
      '/admin/quotas': {
        get: {
          summary: 'List all quotas',
          description: 'Returns all configured client quotas',
          responses: {
            '200': {
              description: 'List of quotas',
              content: {
                'application/json': {
                  schema: {
                    type: 'object',
                    properties: {
                      quotas: {
                        type: 'array',
                        items: {
                          type: 'object',
                          properties: {
                            clientId: {
                              type: 'string',
                            },
                            limits: {
                              type: 'object',
                              properties: {
                                produceMsgsPerSec: {
                                  type: 'number',
                                },
                                consumeMsgsPerSec: {
                                  type: 'number',
                                },
                              },
                            },
                          },
                        },
                      },
                    },
                  },
                },
              },
            },
          },
        },
      },
      '/admin/quotas/{clientId}': {
        put: {
          summary: 'Set client quota',
          description: 'Configures rate limits for a specific client',
          parameters: [
            {
              name: 'clientId',
              in: 'path',
              required: true,
              description: 'Client identifier',
              schema: {
                type: 'string',
              },
            },
          ],
          requestBody: {
            required: true,
            content: {
              'application/json': {
                schema: {
                  type: 'object',
                  properties: {
                    produceMsgsPerSec: {
                      type: 'number',
                      description: 'Maximum send rate per second',
                    },
                    consumeMsgsPerSec: {
                      type: 'number',
                      description: 'Maximum receive rate per second',
                    },
                  },
                },
              },
            },
          },
          responses: {
            '200': {
              description: 'Quota configured',
              content: {
                'application/json': {
                  schema: {
                    type: 'object',
                    properties: {
                      success: {
                        type: 'boolean',
                      },
                    },
                  },
                },
              },
            },
          },
        },
        delete: {
          summary: 'Clear client quota',
          description: 'Removes rate limits for a specific client',
          parameters: [
            {
              name: 'clientId',
              in: 'path',
              required: true,
              description: 'Client identifier',
              schema: {
                type: 'string',
              },
            },
          ],
          responses: {
            '200': {
              description: 'Quota cleared',
              content: {
                'application/json': {
                  schema: {
                    type: 'object',
                    properties: {
                      success: {
                        type: 'boolean',
                      },
                    },
                  },
                },
              },
            },
          },
        },
      },
      '/admin/acls': {
        get: {
          summary: 'List all ACLs',
          description: 'Returns all configured queue ACLs',
          responses: {
            '200': {
              description: 'List of ACLs',
              content: {
                'application/json': {
                  schema: {
                    type: 'object',
                    properties: {
                      acls: {
                        type: 'array',
                        items: {
                          type: 'object',
                          properties: {
                            queueName: {
                              type: 'string',
                            },
                            acl: {
                              type: 'object',
                              properties: {
                                allowSend: {
                                  type: 'array',
                                  items: {
                                    type: 'string',
                                  },
                                },
                                allowReceive: {
                                  type: 'array',
                                  items: {
                                    type: 'string',
                                  },
                                },
                                allowAdmin: {
                                  type: 'array',
                                  items: {
                                    type: 'string',
                                  },
                                },
                              },
                            },
                          },
                        },
                      },
                    },
                  },
                },
              },
            },
          },
        },
      },
      '/admin/acls/{queueName}': {
        get: {
          summary: 'Get queue ACL',
          description: 'Returns the ACL configured for a specific queue',
          parameters: [
            {
              name: 'queueName',
              in: 'path',
              required: true,
              description: 'Name of the queue',
              schema: {
                type: 'string',
              },
            },
          ],
          responses: {
            '200': {
              description: 'Queue ACL',
              content: {
                'application/json': {
                  schema: {
                    type: 'object',
                    properties: {
                      acl: {
                        type: 'object',
                        properties: {
                          allowSend: {
                            type: 'array',
                            items: {
                              type: 'string',
                            },
                          },
                          allowReceive: {
                            type: 'array',
                            items: {
                              type: 'string',
                            },
                          },
                          allowAdmin: {
                            type: 'array',
                            items: {
                              type: 'string',
                            },
                          },
                        },
                      },
                    },
                  },
                },
              },
            },
            '404': {
              description: 'ACL not found',
              content: {
                'application/json': {
                  schema: {
                    $ref: '#/components/schemas/Error',
                  },
                },
              },
            },
          },
        },
        put: {
          summary: 'Set queue ACL',
          description: 'Configures access control for a specific queue',
          parameters: [
            {
              name: 'queueName',
              in: 'path',
              required: true,
              description: 'Name of the queue',
              schema: {
                type: 'string',
              },
            },
          ],
          requestBody: {
            required: true,
            content: {
              'application/json': {
                schema: {
                  type: 'object',
                  properties: {
                    allowSend: {
                      type: 'array',
                      items: {
                        type: 'string',
                      },
                      description: 'Client IDs allowed to send messages',
                    },
                    allowReceive: {
                      type: 'array',
                      items: {
                        type: 'string',
                      },
                      description: 'Client IDs allowed to receive messages',
                    },
                    allowAdmin: {
                      type: 'array',
                      items: {
                        type: 'string',
                      },
                      description: 'Client IDs allowed admin operations',
                    },
                  },
                },
              },
            },
          },
          responses: {
            '200': {
              description: 'ACL configured',
              content: {
                'application/json': {
                  schema: {
                    type: 'object',
                    properties: {
                      success: {
                        type: 'boolean',
                      },
                    },
                  },
                },
              },
            },
          },
        },
        delete: {
          summary: 'Clear queue ACL',
          description: 'Removes access control from a specific queue',
          parameters: [
            {
              name: 'queueName',
              in: 'path',
              required: true,
              description: 'Name of the queue',
              schema: {
                type: 'string',
              },
            },
          ],
          responses: {
            '200': {
              description: 'ACL cleared',
              content: {
                'application/json': {
                  schema: {
                    type: 'object',
                    properties: {
                      success: {
                        type: 'boolean',
                      },
                    },
                  },
                },
              },
            },
          },
        },
      },
    },
  },
  apis: [],
};

export const swaggerSpec = swaggerJsdoc(options);
