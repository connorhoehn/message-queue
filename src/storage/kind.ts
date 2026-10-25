export type MessageStoreKind = 'memory' | 'ddb';

export function resolveMessageStoreKind(
  override?: MessageStoreKind,
  env: Readonly<Record<string, string | undefined>> = process.env,
): MessageStoreKind {
  const raw = (override ?? env.MESSAGE_QUEUE_STORE ?? '').toLowerCase().trim();
  if (raw === 'ddb' || raw === 'dynamodb' || raw === 'dynamo') return 'ddb';
  if (raw === '' || raw === 'memory') return 'memory';
  throw new Error('Invalid MESSAGE_QUEUE_STORE: expected memory, ddb, dynamodb, or dynamo');
}
