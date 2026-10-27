import { evaluateCapabilities, RuntimeCapabilityError, type CapabilityIssue, type CapabilityRequirement } from '@connorhoehn/service-runtime/capabilities';
import { resolveMessageStoreKind, type MessageStoreKind } from '../storage/kind.js';

export type QueueRuntimeProfile = 'local-ephemeral' | 'durable-single' | 'durable-replicated';

export interface QueueRuntimeDeclaration {
  profile: QueueRuntimeProfile;
  replicas: number;
  store: MessageStoreKind;
  capabilities: readonly string[];
}

const profiles: readonly string[] = ['local-ephemeral', 'durable-single', 'durable-replicated'];
const durableRequirements = ['persistent-delivery', 'atomic-claim', 'fenced-receipts',
  'durable-scheduling', 'durable-redrive', 'durable-subscriptions'] as const;

/**
 * These describe the current adapters, not the guarantees their database could
 * offer. `ddb-v2` declares the single-process durable guarantees after passing
 * both its owner acceptance (C3-C5: SIGKILL recovery, fenced receipts, delays,
 * redrive and subscriptions on DynamoDB Local) and the C9 host matrix (outbox ->
 * broker -> consumer -> idempotent result across broker, consumer and store
 * loss). It declares `shared-delivery` too: every claim, receipt, delay,
 * redrive and subscription decision is a conditional DynamoDB write, the only
 * process-local state is a scan hint, and the replicated host matrix (two
 * brokers behind one name, each SIGKILLed while the other serves) passed.
 */
export function queueStorageCapabilities(store: MessageStoreKind): readonly string[] {
  if (store === 'memory') return ['single-process'];
  if (store === 'ddb-v2') return ['single-process', 'persistent-bodies', ...durableRequirements, 'shared-delivery'];
  return ['single-process', 'persistent-bodies'];
}

export function assertQueueRuntime(
  env: Readonly<Record<string, string | undefined>> = process.env,
): QueueRuntimeDeclaration {
  const issues: CapabilityIssue[] = [];
  const production = env.NODE_ENV === 'production';
  const requested = env.MESSAGE_QUEUE_PROFILE?.trim();
  const profile = requested || (production ? undefined : 'local-ephemeral');
  if (!profile || !profiles.includes(profile)) issues.push({ code: 'invalid-declaration', path: 'MESSAGE_QUEUE_PROFILE' });
  const count = env.MESSAGE_QUEUE_REPLICAS?.trim() ?? (profile === 'durable-replicated' ? '2' : '1');
  const replicas = /^\d+$/.test(count) ? Number(count) : NaN;
  if (!Number.isSafeInteger(replicas) || replicas < 1) issues.push({ code: 'invalid-declaration', path: 'MESSAGE_QUEUE_REPLICAS' });
  else if ((profile === 'durable-replicated' && replicas < 2) || (profile !== 'durable-replicated' && replicas > 1)) {
    issues.push({ code: 'invalid-declaration', path: 'MESSAGE_QUEUE_PROFILE', feature: 'replica-count' });
  }
  let store: MessageStoreKind = 'memory';
  try { store = resolveMessageStoreKind(undefined, env); }
  catch { issues.push({ code: 'invalid-declaration', path: 'MESSAGE_QUEUE_STORE' }); }
  if (store === 'ddb-v2' && !env.MESSAGE_QUEUE_DELIVERY_TABLE?.trim()) {
    issues.push({ code: 'invalid-declaration', path: 'MESSAGE_QUEUE_DELIVERY_TABLE' });
  }
  const capabilities = queueStorageCapabilities(store);
  const requirements: CapabilityRequirement[] = [{ feature: 'queue-process', provider: 'queue-store', capabilities: ['single-process'] }];
  if (production || profile === 'durable-single' || profile === 'durable-replicated') {
    requirements.push({ feature: 'queue-delivery', provider: 'queue-store', capabilities: durableRequirements });
  }
  if (profile === 'durable-replicated' || replicas > 1) {
    requirements.push({ feature: 'queue-replication', provider: 'queue-store', capabilities: ['shared-delivery'] });
  }
  issues.push(...evaluateCapabilities([{ id: 'queue-store', capabilities }], requirements).issues);
  if (issues.length) throw new RuntimeCapabilityError(issues);
  return { profile: profile as QueueRuntimeProfile, replicas, store, capabilities };
}
