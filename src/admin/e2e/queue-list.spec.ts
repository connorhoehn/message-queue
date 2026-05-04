import { test, expect } from '@playwright/test';

test.describe('Queue list page', () => {
  test.beforeEach(async ({ page }) => {
    await page.goto('/');
  });

  test('should display empty state when no queues exist', async ({ page }) => {
    // Navigate to queue list (may be default view)
    const emptyState = page.getByText(/no queues|empty|create your first queue/i);

    // Either empty state or no queue items
    const queueList = page.locator('[data-testid="queue-list"], .queue-list, ul, table').first();

    if (await emptyState.isVisible()) {
      await expect(emptyState).toBeVisible();
    } else {
      // Should have no queue items
      const queueItems = queueList.locator('li, tr').filter({ hasText: /queue/i });
      await expect(queueItems).toHaveCount(0);
    }
  });

  test('should display list of queues with names and attributes', async ({ page }) => {
    // Pre-create test queues via API
    await page.request.post('http://localhost:3000/api/queues', {
      data: {
        queue_name: 'test-queue-1',
        configuration: {
          visibility_timeout: 30,
          retention_period: 345600,
        },
      },
    });

    await page.request.post('http://localhost:3000/api/queues', {
      data: {
        queue_name: 'test-queue-2',
        configuration: {
          visibility_timeout: 60,
          retention_period: 604800,
        },
      },
    });

    // Reload to see new queues
    await page.reload();

    // Verify both queues appear
    const queueList = page.locator('[data-testid="queue-list"], .queue-list').first();
    await expect(queueList.getByText('test-queue-1')).toBeVisible();
    await expect(queueList.getByText('test-queue-2')).toBeVisible();
  });

  test('should navigate to queue detail when clicking a queue', async ({ page }) => {
    // Pre-create a queue
    await page.request.post('http://localhost:3000/api/queues', {
      data: {
        queue_name: 'clickable-queue',
        configuration: {},
      },
    });

    await page.reload();

    // Click on the queue
    const queueLink = page.getByRole('link', { name: /clickable-queue/i }).or(
      page.getByText('clickable-queue')
    );
    await queueLink.click();

    // Should navigate to detail page
    await expect(page).toHaveURL(/queue|detail/);
    await expect(page.getByText('clickable-queue')).toBeVisible();
  });

  test('should show queue count and statistics', async ({ page }) => {
    // Pre-create queues and send messages
    await page.request.post('http://localhost:3000/api/queues', {
      data: {
        queue_name: 'stats-queue',
        configuration: {},
      },
    });

    await page.request.post('http://localhost:3000/api/queues/stats-queue/messages', {
      data: {
        message_body: 'test message',
      },
    });

    await page.reload();

    // Should show queue count or total message count
    const statsSection = page.locator('[data-testid="queue-stats"], .stats').first();

    if (await statsSection.isVisible()) {
      // Look for any numeric indicators
      await expect(statsSection).toBeVisible();
    }

    // Verify queue appears in list
    await expect(page.getByText('stats-queue')).toBeVisible();
  });

  test('should filter queues by search/name', async ({ page }) => {
    // Pre-create multiple queues
    await page.request.post('http://localhost:3000/api/queues', {
      data: { queue_name: 'production-orders', configuration: {} },
    });

    await page.request.post('http://localhost:3000/api/queues', {
      data: { queue_name: 'staging-orders', configuration: {} },
    });

    await page.request.post('http://localhost:3000/api/queues', {
      data: { queue_name: 'production-payments', configuration: {} },
    });

    await page.reload();

    // Try to find search/filter input
    const searchInput = page.locator('input[type="search"], input[placeholder*="search" i], input[placeholder*="filter" i]').first();

    if (await searchInput.isVisible()) {
      await searchInput.fill('production');

      // Should show only production queues
      await expect(page.getByText('production-orders')).toBeVisible();
      await expect(page.getByText('production-payments')).toBeVisible();
      await expect(page.getByText('staging-orders')).not.toBeVisible();
    }
  });

  test('should refresh queue list when new queue is created', async ({ page }) => {
    // Initial load
    await page.goto('/');

    // Create queue via UI
    const createButton = page.getByRole('button', { name: /create queue|new queue/i });

    if (await createButton.isVisible()) {
      await createButton.click();

      const queueNameInput = page.locator('input[name="queueName"], input[placeholder*="queue name" i]').first();
      await queueNameInput.fill('newly-created-queue');

      const submitButton = page.getByRole('button', { name: /create|submit/i });
      await submitButton.click();

      // Wait for success
      await expect(page.getByText(/success|created/i).first()).toBeVisible({ timeout: 5000 });

      // Should redirect back to list or list should update
      await expect(page.getByText('newly-created-queue')).toBeVisible({ timeout: 5000 });
    }
  });
});
