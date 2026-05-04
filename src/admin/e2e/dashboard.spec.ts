import { test, expect } from '@playwright/test';

test.describe('Dashboard page', () => {
  test('should load and show system overview', async ({ page }) => {
    // Navigate to dashboard
    await page.goto('/');

    // Verify dashboard renders
    await expect(page.locator('h1, h2').first()).toBeVisible();

    // Should show queue count section (may be 0)
    const queueCount = page.getByText(/queue/i).first();
    await expect(queueCount).toBeVisible();

    // Should show message throughput section
    const throughput = page.getByText(/message|throughput/i).first();
    await expect(throughput).toBeVisible();

    // Take screenshot for journey snapshots
    await page.screenshot({ path: 'test-results/dashboard-overview.png' });
  });

  test('should have no console errors', async ({ page }) => {
    const consoleErrors: string[] = [];

    page.on('console', (msg) => {
      if (msg.type() === 'error') {
        consoleErrors.push(msg.text());
      }
    });

    await page.goto('/');
    await page.waitForLoadState('networkidle');

    // Allow time for any delayed errors
    await page.waitForTimeout(1000);

    expect(consoleErrors).toHaveLength(0);
  });
});
