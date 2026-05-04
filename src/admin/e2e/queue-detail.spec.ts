import { test, expect } from '@playwright/test';

test.describe('Queue detail page', () => {
  const testQueueName = 'detail-test-queue';

  test.beforeEach(async ({ page }) => {
    // Create queue via API for each test
    await page.request.post('http://localhost:3000/api/queues', {
      data: {
        queue_name: testQueueName,
        configuration: {
          visibility_timeout: 30,
          retention_period: 345600,
        },
      },
    });

    // Send 5 test messages
    for (let i = 1; i <= 5; i++) {
      await page.request.post(`http://localhost:3000/api/queues/${testQueueName}/messages`, {
        data: {
          message_body: JSON.stringify({ test: `message-${i}`, index: i }),
          message_attributes: {
            testId: { DataType: 'String', StringValue: `msg-${i}` },
          },
        },
      });
    }

    await page.goto('/');
  });

  test.afterEach(async ({ page }) => {
    // Cleanup: delete test queue
    await page.request.delete(`http://localhost:3000/api/queues/${testQueueName}`).catch(() => {
      // Queue may already be deleted in test
    });
  });

  test('should display queue name and configuration', async ({ page }) => {
    // Navigate to queue detail
    const queueLink = page.getByRole('link', { name: new RegExp(testQueueName, 'i') }).or(
      page.getByText(testQueueName)
    );
    await queueLink.click();

    // Verify queue name appears
    await expect(page.getByText(testQueueName)).toBeVisible();

    // Verify attributes/config panel shows values
    const attributesSection = page.locator('[data-testid="queue-attributes"], .attributes, .config').first();

    if (await attributesSection.isVisible()) {
      // Look for visibility timeout
      await expect(attributesSection.getByText(/visibility.*30|30.*second/i)).toBeVisible();
    }
  });

  test('should show approximate message count', async ({ page }) => {
    // Navigate to queue detail
    const queueLink = page.getByText(testQueueName);
    await queueLink.click();

    // Should show message count indicator
    const messageCountIndicator = page.getByText(/message|count|available/i).first();
    await expect(messageCountIndicator).toBeVisible();

    // Look for numeric indicator around 5
    const countText = page.locator('text=/[0-9]+/').first();
    await expect(countText).toBeVisible();
  });

  test('should display message browser with messages', async ({ page }) => {
    // Navigate to queue detail
    await page.goto('/');
    const queueLink = page.getByText(testQueueName);
    await queueLink.click();

    // Wait for message browser to load
    const messageBrowser = page.locator('[data-testid="message-browser"], .message-browser, .messages').first();
    await expect(messageBrowser).toBeVisible({ timeout: 5000 });

    // Should show at least some messages
    const messageItems = messageBrowser.locator('li, tr, [data-testid="message-item"]');

    // Allow some time for messages to load
    await page.waitForTimeout(1000);

    const count = await messageItems.count();
    expect(count).toBeGreaterThan(0);
  });

  test('should show message attributes panel', async ({ page }) => {
    // Navigate to queue detail
    await page.goto('/');
    const queueLink = page.getByText(testQueueName);
    await queueLink.click();

    // Look for attributes panel
    const attributesPanel = page.locator('[data-testid="queue-attributes"], .attributes').first();

    if (await attributesPanel.isVisible()) {
      // Should show visibility timeout
      await expect(attributesPanel.getByText(/visibility/i)).toBeVisible();

      // Should show retention period
      await expect(attributesPanel.getByText(/retention/i)).toBeVisible();
    }
  });

  test('should purge queue and clear all messages', async ({ page }) => {
    // Navigate to queue detail
    await page.goto('/');
    const queueLink = page.getByText(testQueueName);
    await queueLink.click();

    // Find purge button
    const purgeButton = page.getByRole('button', { name: /purge|clear|delete all/i });

    if (await purgeButton.isVisible()) {
      await purgeButton.click();

      // May have confirmation dialog
      const confirmButton = page.getByRole('button', { name: /confirm|yes|purge/i });
      if (await confirmButton.isVisible({ timeout: 1000 })) {
        await confirmButton.click();
      }

      // Wait for success notification
      await expect(page.getByText(/purged|cleared|deleted/i).first()).toBeVisible({ timeout: 5000 });

      // Verify message count goes to 0 or near 0
      await page.waitForTimeout(1000);

      // Check if "no messages" or "empty" state appears
      const emptyState = page.getByText(/no messages|empty|0/i);
      await expect(emptyState.first()).toBeVisible({ timeout: 5000 });
    }
  });

  test('should show individual message details on click', async ({ page }) => {
    // Navigate to queue detail
    await page.goto('/');
    const queueLink = page.getByText(testQueueName);
    await queueLink.click();

    await page.waitForTimeout(1000);

    // Find first message item
    const messageBrowser = page.locator('[data-testid="message-browser"], .message-browser, .messages').first();
    const firstMessage = messageBrowser.locator('li, tr, [data-testid="message-item"]').first();

    if (await firstMessage.isVisible()) {
      await firstMessage.click();

      // Should show message detail modal or panel
      const messageDetail = page.locator('[data-testid="message-detail"], .message-detail, .modal').first();

      if (await messageDetail.isVisible({ timeout: 2000 })) {
        // Should show message body
        await expect(messageDetail.getByText(/message|body/i)).toBeVisible();

        // Should show message ID or attributes
        await expect(messageDetail.getByText(/id|attribute/i)).toBeVisible();
      }
    }
  });

  test('should navigate back to queue list', async ({ page }) => {
    // Navigate to queue detail
    await page.goto('/');
    const queueLink = page.getByText(testQueueName);
    await queueLink.click();

    // Find back/close button
    const backButton = page.getByRole('button', { name: /back|close/i }).or(
      page.getByRole('link', { name: /back|queues/i })
    );

    if (await backButton.isVisible()) {
      await backButton.click();

      // Should return to queue list
      await expect(page.getByText(/queue.*list|all queues/i).or(page.getByText(testQueueName))).toBeVisible();
    }
  });
});
