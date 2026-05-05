/**
 * Test helpers for Raft cluster operations
 */

export interface RaftNode {
  isLeader(): boolean;
  getLeaderId(): string | null;
}

/**
 * Wait for Raft leader election to complete
 * @param raftNode - The Raft node to check
 * @param timeoutMs - Maximum time to wait in milliseconds
 * @throws Error if leader election doesn't complete within timeout
 */
export async function waitForRaftLeader(
  raftNode: RaftNode,
  timeoutMs: number = 10000
): Promise<void> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (raftNode.isLeader() || raftNode.getLeaderId()) {
      return;
    }
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error(
    `Raft leader election timeout after ${timeoutMs}ms - no leader elected`
  );
}
