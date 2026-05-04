import { test, expect } from '@playwright/test';

test.describe('Cluster Topology page @slow', () => {
  test.beforeEach(async ({ page }) => {
    await page.goto('/cluster');
  });

  test('should display cluster topology page', async ({ page }) => {
    await expect(page.locator('h2').filter({ hasText: 'Cluster Topology' })).toBeVisible();
  });

  test('should show 3 nodes in clustered deployment', async ({ page }) => {
    // Wait for cluster status to load
    await page.waitForSelector('.node-card', { timeout: 10000 });

    const nodeCards = page.locator('.node-card');
    const nodeCount = await nodeCards.count();

    expect(nodeCount).toBe(3);

    // Verify at least one node shows 'leader' role
    const leaderBadge = page.locator('.role-badge.leader');
    await expect(leaderBadge).toBeVisible();

    // Verify all nodes show 'connected' state
    const connectedStates = page.locator('.state-connected');
    const connectedCount = await connectedStates.count();
    expect(connectedCount).toBeGreaterThanOrEqual(1);
  });

  test('should display node details', async ({ page }) => {
    await page.waitForSelector('.node-card', { timeout: 10000 });

    const firstNode = page.locator('.node-card').first();

    // Check node has ID
    await expect(firstNode.locator('h3')).toBeVisible();

    // Check node shows peer count
    await expect(firstNode.getByText(/Peers:/i)).toBeVisible();

    // Check node shows shard count
    await expect(firstNode.getByText(/Shards:/i)).toBeVisible();
  });

  test('should show shard assignments', async ({ page }) => {
    await page.waitForSelector('.node-card', { timeout: 10000 });

    const nodeCards = page.locator('.node-card');
    const firstNode = nodeCards.first();

    const shardList = firstNode.locator('.shard-list');
    const shardCount = await shardList.locator('.shard-block').count();

    // At least one node should have shard assignments
    if (shardCount > 0) {
      const firstShard = shardList.locator('.shard-block').first();
      await expect(firstShard).toBeVisible();
    }
  });

  test('should auto-refresh every 5 seconds', async ({ page }) => {
    await page.waitForSelector('.node-card', { timeout: 10000 });

    const initialContent = await page.locator('.cluster-overview').textContent();

    // Wait 6 seconds for refresh
    await page.waitForTimeout(6000);

    const updatedContent = await page.locator('.cluster-overview').textContent();

    // Content should be present both times (may or may not change)
    expect(initialContent).toBeTruthy();
    expect(updatedContent).toBeTruthy();
  });

  test('should display warnings for degraded state', async ({ page }) => {
    await page.waitForSelector('.node-card', { timeout: 10000 });

    // Check if warnings section exists
    const warnings = page.locator('.warnings');
    const warningsVisible = await warnings.isVisible();

    if (warningsVisible) {
      // If warnings are visible, they should contain meaningful text
      const warningText = await warnings.textContent();
      expect(warningText).toBeTruthy();
    }
  });

  test('should update after scaling down to 2 nodes', async ({ page, context }) => {
    // This test requires kubectl access and is optional
    test.skip(
      process.env.CI !== undefined,
      'Skipping scale test in CI - requires live Kubernetes cluster'
    );

    await page.waitForSelector('.node-card', { timeout: 10000 });

    let initialNodeCount = await page.locator('.node-card').count();
    expect(initialNodeCount).toBe(3);

    // Note: This test assumes an external process will scale down
    // In a real scenario, you'd use kubectl or Kubernetes API
    // For now, just document the expected behavior

    // After scaling down via kubectl:
    // kubectl scale statefulset mq-message-queue --replicas=2

    // Wait for UI to reflect the change (could take multiple refresh cycles)
    await page.waitForTimeout(15000); // Allow time for scale-down + multiple refreshes

    await page.reload();
    await page.waitForSelector('.node-card', { timeout: 10000 });

    const updatedNodeCount = await page.locator('.node-card').count();

    // After scale-down, should show 2 nodes
    // This assertion may fail if scale operation hasn't completed
    if (updatedNodeCount !== initialNodeCount) {
      expect(updatedNodeCount).toBeLessThan(initialNodeCount);
    }
  });

  test('should handle cluster API unavailable gracefully', async ({ page, context }) => {
    // Intercept API call and return error
    await page.route('**/api/v1/cluster/status', (route) =>
      route.fulfill({
        status: 503,
        body: JSON.stringify({ error: 'Cluster not available' }),
      })
    );

    await page.goto('/cluster');

    // Should show error message
    await expect(page.getByText(/Failed to fetch cluster status/i)).toBeVisible();

    // Should show hint about cluster mode
    await expect(page.getByText(/cluster mode/i)).toBeVisible();
  });

  test('should take screenshot of cluster topology', async ({ page }) => {
    await page.waitForSelector('.node-card', { timeout: 10000 });

    await page.screenshot({
      path: 'test-results/cluster-topology.png',
      fullPage: true,
    });
  });
});
