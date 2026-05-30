// hub#1011 unit coverage for the cross-DC replication wrapper.
// Three things under test:
//   1. `parseReplicationPairs` config validation (covers the "400 on
//      malformed REPLICATION_PAIRS" boot-time path).
//   2. `CrossDCReplicationService` lifecycle (idle -> running -> stopped),
//      idempotency of stop, double-start raises the typed error.
//   3. `buildReplicationServices` constructs a stable pairKey map.
//
// Per the design block in `.planning/ROADMAP.md` the wrapper boots with
// empty sourceFeeds; tests here exercise that path. A separate test
// passes a tiny in-memory feed to verify lag-status surfacing.

import { InMemoryChangeFeed } from 'distributed-core/replication';
import {
  CrossDCReplicationService,
  ReplicationAlreadyRunningError,
  ReplicationConfigError,
  buildReplicationServices,
  pairKey,
  parseReplicationPairs,
} from '../CrossDCReplication.js';

describe('parseReplicationPairs', () => {
  it('returns [] for undefined / empty / whitespace', () => {
    expect(parseReplicationPairs(undefined)).toEqual([]);
    expect(parseReplicationPairs('')).toEqual([]);
    expect(parseReplicationPairs('   ')).toEqual([]);
  });

  it('throws when JSON is malformed', () => {
    expect(() => parseReplicationPairs('not-json')).toThrow(ReplicationConfigError);
  });

  it('throws when not an array', () => {
    expect(() => parseReplicationPairs('{"foo":"bar"}')).toThrow(
      /must be a JSON array/,
    );
  });

  it('throws when an entry is missing a required field', () => {
    expect(() =>
      parseReplicationPairs(
        JSON.stringify([
          { source_cluster_id: 'a', target_cluster_id: 'b', queues: ['q'] },
        ]),
      ),
    ).toThrow(/target_base_url is required/);
  });

  it('throws when source equals target', () => {
    expect(() =>
      parseReplicationPairs(
        JSON.stringify([
          {
            source_cluster_id: 'a',
            target_cluster_id: 'a',
            target_base_url: 'http://x',
            queues: ['q'],
          },
        ]),
      ),
    ).toThrow(/source and target cluster ids must differ/);
  });

  it('throws when queues is not a non-empty array of strings', () => {
    expect(() =>
      parseReplicationPairs(
        JSON.stringify([
          {
            source_cluster_id: 'a',
            target_cluster_id: 'b',
            target_base_url: 'http://x',
            queues: [],
          },
        ]),
      ),
    ).not.toThrow(); // empty queues OK (operator can defer queue list)

    expect(() =>
      parseReplicationPairs(
        JSON.stringify([
          {
            source_cluster_id: 'a',
            target_cluster_id: 'b',
            target_base_url: 'http://x',
            queues: ['ok', 42],
          },
        ]),
      ),
    ).toThrow(/queues must be a non-empty array of strings/);
  });

  it('throws on duplicate pair', () => {
    expect(() =>
      parseReplicationPairs(
        JSON.stringify([
          {
            source_cluster_id: 'a',
            target_cluster_id: 'b',
            target_base_url: 'http://x',
            queues: ['q'],
          },
          {
            source_cluster_id: 'a',
            target_cluster_id: 'b',
            target_base_url: 'http://y',
            queues: ['q'],
          },
        ]),
      ),
    ).toThrow(/duplicate pair a:b/);
  });

  it('parses a valid array', () => {
    const out = parseReplicationPairs(
      JSON.stringify([
        {
          source_cluster_id: 'us-east-1',
          target_cluster_id: 'us-west-2',
          target_base_url: 'http://west.example:3000',
          queues: ['orders', 'inventory'],
          policy: { name: 'async' },
          auth_token: 'shh',
        },
      ]),
    );
    expect(out).toHaveLength(1);
    expect(out[0].source_cluster_id).toBe('us-east-1');
    expect(out[0].policy?.name).toBe('async');
    expect(out[0].auth_token).toBe('shh');
  });

  // hub#1122 — branch coverage for boot-time config validation.
  // Each case here exercises a branch that the broader-scope tests
  // above don't reach. Phrased as "an operator's JSON typo of shape X
  // fails loud with message Y" so the failure modes stay grep-able.
  describe('boot-time validation branch coverage (hub#1122)', () => {
    it('rejects a null array entry', () => {
      expect(() => parseReplicationPairs(JSON.stringify([null]))).toThrow(
        /REPLICATION_PAIRS\[0\] must be an object/,
      );
    });

    it('rejects a non-object array entry (string / number)', () => {
      expect(() => parseReplicationPairs(JSON.stringify(['oops']))).toThrow(
        /REPLICATION_PAIRS\[0\] must be an object/,
      );
      expect(() => parseReplicationPairs(JSON.stringify([42]))).toThrow(
        /REPLICATION_PAIRS\[0\] must be an object/,
      );
    });

    it('rejects a missing source_cluster_id', () => {
      expect(() =>
        parseReplicationPairs(
          JSON.stringify([
            {
              target_cluster_id: 'b',
              target_base_url: 'http://x',
              queues: ['q'],
            },
          ]),
        ),
      ).toThrow(/source_cluster_id is required/);
    });

    it('rejects an empty-string source_cluster_id', () => {
      expect(() =>
        parseReplicationPairs(
          JSON.stringify([
            {
              source_cluster_id: '',
              target_cluster_id: 'b',
              target_base_url: 'http://x',
              queues: ['q'],
            },
          ]),
        ),
      ).toThrow(/source_cluster_id is required/);
    });

    it('rejects a missing target_cluster_id', () => {
      expect(() =>
        parseReplicationPairs(
          JSON.stringify([
            {
              source_cluster_id: 'a',
              target_base_url: 'http://x',
              queues: ['q'],
            },
          ]),
        ),
      ).toThrow(/target_cluster_id is required/);
    });

    it('rejects queues that is not an array (e.g. a string)', () => {
      expect(() =>
        parseReplicationPairs(
          JSON.stringify([
            {
              source_cluster_id: 'a',
              target_cluster_id: 'b',
              target_base_url: 'http://x',
              queues: 'orders',
            },
          ]),
        ),
      ).toThrow(/queues must be a non-empty array of strings/);
    });

    it('rejects queues containing an empty string', () => {
      expect(() =>
        parseReplicationPairs(
          JSON.stringify([
            {
              source_cluster_id: 'a',
              target_cluster_id: 'b',
              target_base_url: 'http://x',
              queues: ['ok', ''],
            },
          ]),
        ),
      ).toThrow(/queues must be a non-empty array of strings/);
    });

    it('treats null policy as undefined (no throw, policy dropped)', () => {
      const out = parseReplicationPairs(
        JSON.stringify([
          {
            source_cluster_id: 'a',
            target_cluster_id: 'b',
            target_base_url: 'http://x',
            queues: ['q'],
            policy: null,
          },
        ]),
      );
      expect(out).toHaveLength(1);
      expect(out[0].policy).toBeUndefined();
    });

    it('treats non-object policy as undefined (silently dropped)', () => {
      const out = parseReplicationPairs(
        JSON.stringify([
          {
            source_cluster_id: 'a',
            target_cluster_id: 'b',
            target_base_url: 'http://x',
            queues: ['q'],
            policy: 'async',
          },
        ]),
      );
      expect(out[0].policy).toBeUndefined();
    });

    it('drops a non-string auth_token silently', () => {
      const out = parseReplicationPairs(
        JSON.stringify([
          {
            source_cluster_id: 'a',
            target_cluster_id: 'b',
            target_base_url: 'http://x',
            queues: ['q'],
            auth_token: 12345,
          },
        ]),
      );
      expect(out[0].auth_token).toBeUndefined();
    });
  });
});

describe('pairKey', () => {
  it('produces stable source:target format', () => {
    expect(pairKey({ source_cluster_id: 'a', target_cluster_id: 'b' })).toBe('a:b');
  });
});

describe('parseReplicationPairs — boot-time validation branches', () => {
  // Boot-time config path (REPLICATION_PAIRS env → loadConfig() → server bootstrap).
  // A parse throw here prevents the replication-routes wiring from constructing,
  // so the validation branches must fail loudly, not silently coerce. These 8
  // cases exercise branches not covered by the existing parse suite above.

  const baseEntry = {
    source_cluster_id: 'a',
    target_cluster_id: 'b',
    target_base_url: 'http://x',
    queues: ['q'],
  };

  it('throws when source_cluster_id is the empty string', () => {
    expect(() =>
      parseReplicationPairs(
        JSON.stringify([{ ...baseEntry, source_cluster_id: '' }]),
      ),
    ).toThrow(/source_cluster_id is required/);
  });

  it('throws when target_cluster_id is missing', () => {
    const { target_cluster_id: _omit, ...rest } = baseEntry;
    expect(() => parseReplicationPairs(JSON.stringify([rest]))).toThrow(
      /target_cluster_id is required/,
    );
  });

  it('throws when target_base_url is the empty string', () => {
    expect(() =>
      parseReplicationPairs(
        JSON.stringify([{ ...baseEntry, target_base_url: '' }]),
      ),
    ).toThrow(/target_base_url is required/);
  });

  it('throws when queues is a string instead of an array', () => {
    expect(() =>
      parseReplicationPairs(
        JSON.stringify([{ ...baseEntry, queues: 'q' }]),
      ),
    ).toThrow(/queues must be a non-empty array of strings/);
  });

  it('throws when queues contains an empty-string entry', () => {
    expect(() =>
      parseReplicationPairs(
        JSON.stringify([{ ...baseEntry, queues: [''] }]),
      ),
    ).toThrow(/queues must be a non-empty array of strings/);
  });

  it('silently drops a string-typed policy (only object policies are accepted)', () => {
    // Pinned contract: strings are coerced to undefined, not surfaced as a
    // typed policy. A future refactor that starts honoring string policies
    // (e.g. `policy: "async"`) would break this test and force a
    // documentation update.
    const out = parseReplicationPairs(
      JSON.stringify([{ ...baseEntry, policy: 'async' }]),
    );
    expect(out).toHaveLength(1);
    expect(out[0].policy).toBeUndefined();
  });

  it('treats policy=null the same as policy=undefined (drops to undefined)', () => {
    const out = parseReplicationPairs(
      JSON.stringify([{ ...baseEntry, policy: null }]),
    );
    expect(out).toHaveLength(1);
    expect(out[0].policy).toBeUndefined();
  });

  it('silently drops a non-string auth_token (only strings are accepted)', () => {
    // Pinned contract: numbers/null/etc. are coerced to undefined. Catches
    // a future regression that starts forwarding a typo'd numeric token to
    // the apply transport.
    const outNum = parseReplicationPairs(
      JSON.stringify([{ ...baseEntry, auth_token: 42 }]),
    );
    expect(outNum[0].auth_token).toBeUndefined();

    const outNull = parseReplicationPairs(
      JSON.stringify([{ ...baseEntry, auth_token: null }]),
    );
    expect(outNull[0].auth_token).toBeUndefined();
  });
});

describe('CrossDCReplicationService lifecycle', () => {
  const basePair = {
    source_cluster_id: 'us-east-1',
    target_cluster_id: 'us-west-2',
    target_base_url: 'http://west.example:3000',
    queues: ['orders'],
  };

  it('boots idle and reports active=false', () => {
    const svc = new CrossDCReplicationService({ pair: basePair });
    expect(svc.isActive()).toBe(false);
    const status = svc.getReplicationStatus();
    expect(status.active).toBe(false);
    expect(status.source_cluster_id).toBe('us-east-1');
    expect(status.queues).toEqual(['orders']);
  });

  it('start transitions to active=true and getStatus reflects it', async () => {
    const svc = new CrossDCReplicationService({ pair: basePair });
    const status = await svc.startReplication();
    expect(status.active).toBe(true);
    expect(svc.isActive()).toBe(true);
  });

  it('startReplication twice throws ReplicationAlreadyRunningError', async () => {
    const svc = new CrossDCReplicationService({ pair: basePair });
    await svc.startReplication();
    await expect(svc.startReplication()).rejects.toThrow(ReplicationAlreadyRunningError);
  });

  it('stopReplication is idempotent (idle and running)', async () => {
    const svc = new CrossDCReplicationService({ pair: basePair });
    // From idle.
    let status = await svc.stopReplication();
    expect(status.active).toBe(false);
    // After start.
    await svc.startReplication();
    status = await svc.stopReplication();
    expect(status.active).toBe(false);
    // Double stop.
    status = await svc.stopReplication();
    expect(status.active).toBe(false);
  });

  it('reports empty stats when no source feeds are wired', async () => {
    const svc = new CrossDCReplicationService({ pair: basePair });
    await svc.startReplication();
    const status = await svc.getReplicationStatusWithLag();
    expect(status.stats).toEqual([]);
    expect(status.lag_ms).toBe(0);
  });

  it('start aborts cleanly with a no-op feed (apply transport not exercised)', async () => {
    const feed = new InMemoryChangeFeed<string, string>('p0');
    const svc = new CrossDCReplicationService({
      pair: basePair,
      sourceFeeds: [feed],
    });
    await svc.startReplication();
    const lag = await svc.getReplicationLag();
    expect(lag).toHaveLength(1);
    expect(lag[0].partition).toBe('p0');
    expect(lag[0].opaque).toBe(false);
    await svc.stopReplication();
  });
});

describe('buildReplicationServices', () => {
  it('produces a Map keyed by source:target', () => {
    const map = buildReplicationServices([
      {
        source_cluster_id: 'a',
        target_cluster_id: 'b',
        target_base_url: 'http://b',
        queues: ['q'],
      },
      {
        source_cluster_id: 'a',
        target_cluster_id: 'c',
        target_base_url: 'http://c',
        queues: ['q'],
      },
    ]);
    expect(map.size).toBe(2);
    expect(map.has('a:b')).toBe(true);
    expect(map.has('a:c')).toBe(true);
    expect(map.get('a:b')?.getPair().target_base_url).toBe('http://b');
  });
});
