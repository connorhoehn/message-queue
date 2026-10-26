import { deliveryConfiguration, MAX_RETENTION_SECONDS } from '../../src/storage/delivery/configuration.js';

describe('ddb-v2 delivery configuration retention', () => {
  it.each([30, 90, 365])('accepts the %i-day retention declared catalog events request', (days) => {
    expect(deliveryConfiguration('declared-events', { message_retention_period_seconds: days * 86_400 })
      .message_retention_period_seconds).toBe(days * 86_400);
  });

  it.each([59, MAX_RETENTION_SECONDS + 1, 1.5])('rejects %p seconds', (seconds) => {
    expect(() => deliveryConfiguration('declared-events', { message_retention_period_seconds: seconds }))
      .toThrow('message_retention_period_seconds must be an integer');
  });
});
