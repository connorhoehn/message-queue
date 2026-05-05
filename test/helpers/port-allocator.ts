// Port allocation for cluster tests to avoid conflicts
// Each suite gets a unique port range: base + (suiteIndex * 100)

const PORT_BASE = 30000;
const PORTS_PER_SUITE = 100;
const suiteRegistry = new Map<string, number>();
let nextSuiteIndex = 0;

/**
 * Allocate a unique port range for a test suite.
 * Returns the base port for this suite - tests can use basePort, basePort+1, etc.
 *
 * @param suiteId Unique identifier for the test suite (e.g., 'cluster-failover')
 * @returns Base port for this suite's nodes
 */
export function allocatePortRange(suiteId: string): number {
  if (suiteRegistry.has(suiteId)) {
    return suiteRegistry.get(suiteId)!;
  }

  const suiteIndex = nextSuiteIndex++;
  const basePort = PORT_BASE + (suiteIndex * PORTS_PER_SUITE);
  suiteRegistry.set(suiteId, basePort);

  return basePort;
}

/**
 * Reset the port allocator (for test isolation, not used in production)
 */
export function resetPortAllocator(): void {
  suiteRegistry.clear();
  nextSuiteIndex = 0;
}
