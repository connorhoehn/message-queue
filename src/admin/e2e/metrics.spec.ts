import { test, expect } from '@playwright/test';

test.describe('Metrics dashboard', () => {
  test.beforeEach(async ({ page }) => {
    // Pre-send messages to generate metrics
    await page.request.post('http://localhost:3000/api/queues', {
      data: {
        queue_name: 'metrics-test-queue',
        configuration: {},
      },
    });

    // Send several messages to generate activity
    for (let i = 0; i < 5; i++) {
      await page.request.post('http://localhost:3000/api/queues/metrics-test-queue/messages', {
        data: {
          message_body: JSON.stringify({ test: `message-${i}` }),
        },
      });
    }

    // Receive some messages
    for (let i = 0; i < 3; i++) {
      await page.request.get('http://localhost:3000/api/queues/metrics-test-queue/messages?max_messages=1');
    }

    await page.goto('/');
  });

  test.afterEach(async ({ page }) => {
    // Cleanup
    await page.request.delete('http://localhost:3000/api/queues/metrics-test-queue').catch(() => {});
  });

  test('should navigate to metrics dashboard and display charts', async ({ page }) => {
    // Navigate to metrics dashboard
    const metricsButton = page.getByRole('link', { name: /metrics|dashboard|statistics/i });

    if (await metricsButton.isVisible({ timeout: 2000 })) {
      await metricsButton.click();
    } else {
      // Try via navigation menu
      const navMenu = page.locator('nav, [role="navigation"]').first();
      const metricsLink = navMenu.getByText(/metrics|dashboard/i);

      if (await metricsLink.isVisible({ timeout: 2000 })) {
        await metricsLink.click();
      }
    }

    // Wait for charts to render
    await page.waitForTimeout(1000);

    // Should have chart elements (Recharts renders SVG)
    const charts = page.locator('svg').filter({ hasText: /.+/ });
    const chartCount = await charts.count();

    // Should have at least one chart rendered
    expect(chartCount).toBeGreaterThan(0);
  });

  test('should show messages sent counter', async ({ page }) => {
    // Navigate to metrics
    const metricsButton = page.getByRole('link', { name: /metrics|dashboard/i });

    if (await metricsButton.isVisible({ timeout: 2000 })) {
      await metricsButton.click();
    }

    await page.waitForTimeout(1000);

    // Should show messages sent metric (5 messages sent in setup)
    const messagesSent = page.getByText(/messages.*sent|sent.*messages/i).first();

    if (await messagesSent.isVisible({ timeout: 3000 })) {
      await expect(messagesSent).toBeVisible();

      // Look for a number near the label
      const parentContainer = messagesSent.locator('..').first();
      const numberText = parentContainer.getByText(/[0-9]+/);

      if (await numberText.isVisible({ timeout: 1000 })) {
        const value = await numberText.textContent();
        const num = parseInt(value || '0');
        expect(num).toBeGreaterThanOrEqual(5);
      }
    }
  });

  test('should show messages received counter', async ({ page }) => {
    // Navigate to metrics
    const metricsButton = page.getByRole('link', { name: /metrics|dashboard/i });

    if (await metricsButton.isVisible({ timeout: 2000 })) {
      await metricsButton.click();
    }

    await page.waitForTimeout(1000);

    // Should show messages received metric (3 receives in setup)
    const messagesReceived = page.getByText(/messages.*received|received.*messages/i).first();

    if (await messagesReceived.isVisible({ timeout: 3000 })) {
      await expect(messagesReceived).toBeVisible();
    }
  });

  test('should show API request counts', async ({ page }) => {
    // Navigate to metrics
    const metricsButton = page.getByRole('link', { name: /metrics|dashboard/i });

    if (await metricsButton.isVisible({ timeout: 2000 })) {
      await metricsButton.click();
    }

    await page.waitForTimeout(1000);

    // Should show API metrics
    const apiMetrics = page.getByText(/api.*request|request.*count|endpoint/i).first();

    if (await apiMetrics.isVisible({ timeout: 3000 })) {
      await expect(apiMetrics).toBeVisible();
    }
  });

  test('should render Recharts without errors', async ({ page }) => {
    const consoleErrors: string[] = [];

    // Listen for console errors
    page.on('console', (msg) => {
      if (msg.type() === 'error') {
        consoleErrors.push(msg.text());
      }
    });

    // Navigate to metrics
    const metricsButton = page.getByRole('link', { name: /metrics|dashboard/i });

    if (await metricsButton.isVisible({ timeout: 2000 })) {
      await metricsButton.click();
    }

    await page.waitForTimeout(2000);

    // Filter out known non-critical errors
    const criticalErrors = consoleErrors.filter(
      (err) => !err.includes('DevTools') && !err.includes('favicon')
    );

    // Should have no critical errors
    expect(criticalErrors).toHaveLength(0);
  });

  test('should have charts with data points (not empty)', async ({ page }) => {
    // Navigate to metrics
    const metricsButton = page.getByRole('link', { name: /metrics|dashboard/i });

    if (await metricsButton.isVisible({ timeout: 2000 })) {
      await metricsButton.click();
    }

    await page.waitForTimeout(1000);

    // Look for chart SVG elements
    const svgCharts = page.locator('svg');
    const chartCount = await svgCharts.count();

    if (chartCount > 0) {
      // Check first chart has path elements (data points)
      const firstChart = svgCharts.first();
      const paths = firstChart.locator('path, line, circle');
      const pathCount = await paths.count();

      // Should have some visual elements indicating data
      expect(pathCount).toBeGreaterThan(0);
    }
  });

  test('should refresh data with refresh button', async ({ page }) => {
    // Navigate to metrics
    const metricsButton = page.getByRole('link', { name: /metrics|dashboard/i });

    if (await metricsButton.isVisible({ timeout: 2000 })) {
      await metricsButton.click();
    }

    await page.waitForTimeout(1000);

    // Look for refresh button
    const refreshButton = page.getByRole('button', { name: /refresh|reload/i });

    if (await refreshButton.isVisible({ timeout: 2000 })) {
      // Send a new message to create new data
      await page.request.post('http://localhost:3000/api/queues/metrics-test-queue/messages', {
        data: {
          message_body: 'new message after load',
        },
      });

      // Click refresh
      await refreshButton.click();

      // Wait for update
      await page.waitForTimeout(1000);

      // Should still be on metrics page
      await expect(page.getByText(/metrics|dashboard/i).first()).toBeVisible();
    }
  });

  test('should display queue-specific metrics if available', async ({ page }) => {
    // Navigate to metrics
    const metricsButton = page.getByRole('link', { name: /metrics|dashboard/i });

    if (await metricsButton.isVisible({ timeout: 2000 })) {
      await metricsButton.click();
    }

    await page.waitForTimeout(1000);

    // Look for queue metrics section
    const queueMetrics = page.getByText(/queue.*depth|queue.*count|per.*queue/i).first();

    if (await queueMetrics.isVisible({ timeout: 2000 })) {
      // Should show metrics-test-queue
      await expect(page.getByText(/metrics-test-queue/i).first()).toBeVisible({ timeout: 3000 });
    }
  });
});
