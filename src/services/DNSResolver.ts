// DNS resolver with exponential backoff for StatefulSet pod discovery

import { promises as dns } from 'dns';
import logger from '../logger.js';

export interface ResolutionResult {
  host: string;
  port: number;
  resolved: boolean;
  address?: string;
}

export interface ResolverOptions {
  maxRetries?: number;
  initialDelayMs?: number;
  maxDelayMs?: number;
  backoffFactor?: number;
}

const DEFAULT_OPTIONS: Required<ResolverOptions> = {
  maxRetries: 5,
  initialDelayMs: 500,
  maxDelayMs: 8000,
  backoffFactor: 2,
};

async function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function resolveSingleHost(
  host: string,
  port: number,
  options: Required<ResolverOptions>
): Promise<ResolutionResult> {
  let lastError: Error | null = null;
  let delayMs = options.initialDelayMs;

  for (let attempt = 0; attempt <= options.maxRetries; attempt++) {
    try {
      logger.debug({ host, port, attempt }, 'Attempting DNS resolution');
      const addresses = await dns.resolve4(host);

      if (addresses.length > 0) {
        logger.info({ host, port, address: addresses[0] }, 'DNS resolution succeeded');
        return {
          host,
          port,
          resolved: true,
          address: addresses[0],
        };
      }
    } catch (error) {
      lastError = error instanceof Error ? error : new Error(String(error));
      logger.debug(
        { host, port, attempt, error: lastError.message },
        'DNS resolution failed, will retry'
      );
    }

    if (attempt < options.maxRetries) {
      await sleep(delayMs);
      delayMs = Math.min(delayMs * options.backoffFactor, options.maxDelayMs);
    }
  }

  logger.warn(
    { host, port, attempts: options.maxRetries + 1, error: lastError?.message },
    'DNS resolution failed after all retries'
  );

  return {
    host,
    port,
    resolved: false,
  };
}

export async function resolveSeedNodes(
  seedNodes: string[],
  options?: ResolverOptions
): Promise<string[]> {
  const opts = { ...DEFAULT_OPTIONS, ...options };

  if (seedNodes.length === 0) {
    logger.warn({ seedNodesCount: 0 }, 'No seed nodes provided, cluster discovery may fail');
    return [];
  }

  logger.info({ seedNodes, options: opts }, 'Starting DNS resolution for seed nodes');

  const results: ResolutionResult[] = [];

  for (const seedNode of seedNodes) {
    const match = seedNode.match(/^([^:]+):(\d+)$/);
    if (!match) {
      logger.error({ seedNode }, 'Invalid seed node format, expected host:port');
      continue;
    }

    const [, host, portStr] = match;
    const port = parseInt(portStr, 10);

    const result = await resolveSingleHost(host, port, opts);
    results.push(result);
  }

  const resolved = results.filter((r) => r.resolved).map((r) => `${r.host}:${r.port}`);

  const failed = results.filter((r) => !r.resolved).map((r) => r.host);

  if (failed.length > 0) {
    logger.warn({ failed }, 'Some seed nodes failed DNS resolution');
  }

  if (resolved.length === 0) {
    logger.error({ attempted: seedNodes.length, resolved: 0 }, 'No seed nodes could be resolved, cluster formation will likely fail');
  }

  logger.info({ resolved: resolved.length, failed: failed.length }, 'DNS resolution complete');

  return resolved;
}

export function getPrimarySeed(seedNodes: string[]): string | null {
  if (seedNodes.length === 0) {
    return null;
  }

  const pod0Pattern = /-0\./;
  const pod0 = seedNodes.find((node) => pod0Pattern.test(node));

  if (pod0) {
    return pod0;
  }

  return seedNodes[0];
}
