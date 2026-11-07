// The Helm chart must deploy with authentication on by default: production
// mode, queue ACLs enforced, both auth keys read from a Kubernetes Secret,
// and the network policy rendered.

import { execFileSync } from 'child_process';
import { createRequire } from 'module';
import path from 'path';

const require = createRequire(import.meta.url);
// js-yaml is hoisted from the dev toolchain (eslint); there is no direct dependency.
const yaml = require('js-yaml') as { loadAll(input: string): unknown[] };

const chart = path.resolve(process.cwd(), 'helm/message-queue');

function helmAvailable(): boolean {
  try {
    execFileSync('helm', ['version', '--short'], { stdio: 'ignore' });
    return true;
  } catch {
    return false;
  }
}

type Doc = { kind?: string; metadata?: { name?: string }; data?: Record<string, string>; spec?: any };

const ALLOWED = 'auth.allowedServices=platform-api';

function helmTemplate(set: string[]): string {
  const args = ['template', 'mq', chart];
  for (const s of set) args.push('--set', s);
  return execFileSync('helm', args, { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
}

function render(...set: string[]): Doc[] {
  const args = ['template', 'mq', chart, '--set', ALLOWED];
  for (const s of set) args.push('--set', s);
  const out = execFileSync('helm', args, { encoding: 'utf8' });
  return (yaml.loadAll(out) as Doc[]).filter(Boolean);
}

function containers(docs: Doc[]): Array<{ owner: string; c: any }> {
  return docs
    .filter((d) => ['StatefulSet', 'Deployment', 'DaemonSet', 'Job'].includes(d.kind ?? ''))
    .flatMap((d) => [
      ...(d.spec?.template?.spec?.containers ?? []),
      ...(d.spec?.template?.spec?.initContainers ?? []),
    ].map((c: any) => ({ owner: `${d.kind}/${d.metadata?.name}`, c })));
}

function secretRef(c: any, envName: string): { name: string; key: string; optional?: boolean } | undefined {
  const entry = (c.env ?? []).find((e: any) => e.name === envName);
  return entry?.valueFrom?.secretKeyRef;
}

const describeHelm = helmAvailable() ? describe : describe.skip;

describeHelm('helm chart: authentication on by default', () => {
  it('renders with default values and allows the four known internal callers', () => {
    const cm = helmTemplate([]);
    const docs = (yaml.loadAll(cm) as Doc[]).filter(Boolean);
    const cfg = docs.find((d) => d.kind === 'ConfigMap');
    expect(cfg?.data?.MQ_SERVICE_AUTH_ALLOWED_SERVICES).toBe(
      'event-catalog,orgiq-middleware,platform-api,realtime-examples');
  });

  it('joins a list-form allowedServices with commas', () => {
    const args = ['template', 'mq', chart, '--set', 'auth.allowedServices[0]=platform-api',
      '--set', 'auth.allowedServices[1]=event-catalog'];
    const docs = (yaml.loadAll(execFileSync('helm', args, { encoding: 'utf8' })) as Doc[]).filter(Boolean);
    const cm = docs.find((d) => d.kind === 'ConfigMap');
    expect(cm?.data?.MQ_SERVICE_AUTH_ALLOWED_SERVICES).toBe('platform-api,event-catalog');
  });

  it('refuses an explicitly emptied allowedServices (null, empty string)', () => {
    let message = '';
    try {
      helmTemplate(['auth.allowedServices=null']);
    } catch (err) {
      message = String((err as { stderr?: string }).stderr ?? err);
    }
    expect(message).toMatch(/auth\.allowedServices is required/);
    message = '';
    try {
      helmTemplate(['auth.allowedServices=']);
    } catch (err) {
      message = String((err as { stderr?: string }).stderr ?? err);
    }
    expect(message).toMatch(/auth\.allowedServices is required/);
  });

  it('passes the allowed services to the server', () => {
    const cm = render().find((d) => d.kind === 'ConfigMap');
    expect(cm?.data?.MQ_SERVICE_AUTH_ALLOWED_SERVICES).toBe('platform-api');
  });

  it('renders no container lacking the auth secret references (defaults plus the required allowedServices)', () => {
    const docs = render();
    const all = containers(docs);
    expect(all.length).toBeGreaterThan(0);
    for (const { owner, c } of all) {
      for (const name of ['MQ_SERVICE_AUTH_SECRET', 'MQ_ADMIN_TOKEN']) {
        const ref = secretRef(c, name);
        expect({ owner, name, ref }).toEqual({
          owner,
          name,
          ref: expect.objectContaining({ name: 'mq-message-queue-auth' }),
        });
        expect(ref?.optional).not.toBe(true);
      }
    }
  });

  it('sets production mode and queue ACL enforcement in the config map', () => {
    const cm = render().find((d) => d.kind === 'ConfigMap');
    expect(cm?.data?.NODE_ENV).toBe('production');
    expect(cm?.data?.AUTH_ENABLED).toBe('true');
    // Secrets never land in the config map.
    expect(cm?.data).not.toHaveProperty('MQ_SERVICE_AUTH_SECRET');
    expect(cm?.data).not.toHaveProperty('MQ_ADMIN_TOKEN');
  });

  it('renders the network policy by default', () => {
    expect(render().some((d) => d.kind === 'NetworkPolicy')).toBe(true);
  });

  it('does not template a Secret unless a value is given', () => {
    expect(render().some((d) => d.kind === 'Secret')).toBe(false);
  });

  it('templates a Secret from values and references it', () => {
    const docs = render('auth.serviceAuthSecret=s3cret-value-for-test', 'auth.adminToken=admin-value');
    const secret = docs.find((d) => d.kind === 'Secret') as any;
    expect(secret?.metadata?.name).toBe('mq-message-queue-auth');
    const data = secret.stringData ?? {};
    expect(data.MQ_SERVICE_AUTH_SECRET).toBe('s3cret-value-for-test');
    expect(data.MQ_ADMIN_TOKEN).toBe('admin-value');
    for (const { c } of containers(docs)) {
      expect(secretRef(c, 'MQ_SERVICE_AUTH_SECRET')?.name).toBe('mq-message-queue-auth');
    }
  });

  it('uses an existing Secret by name without templating one', () => {
    const docs = render('auth.existingSecret=platform-mq-auth');
    expect(docs.some((d) => d.kind === 'Secret')).toBe(false);
    for (const { c } of containers(docs)) {
      expect(secretRef(c, 'MQ_SERVICE_AUTH_SECRET')?.name).toBe('platform-mq-auth');
      expect(secretRef(c, 'MQ_ADMIN_TOKEN')?.name).toBe('platform-mq-auth');
    }
  });
});
