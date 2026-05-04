import { test, expect } from '@playwright/test';

test.describe('Golden path: full queue lifecycle journey', () => {
  const journeyQueueName = 'golden-path-journey-queue';

  test.afterEach(async ({ page }) => {
    // Cleanup: delete test queue if still exists
    await page.request.delete(`http://localhost:3000/api/queues/${journeyQueueName}`).catch(() => {});
  });

  test('should complete full user journey: create queue, send, receive, delete, cleanup', async ({
    page,
  }) => {
    // Step 1: Land on dashboard
    await page.goto('/');
    await expect(page.locator('h1, h2').first()).toBeVisible();
    await page.screenshot({ path: 'test-results/golden-path-01-dashboard.png' });

    // Step 2: Navigate to create queue
    const createButton = page.getByRole('button', { name: /create queue|new queue/i });
    await createButton.click();
    await page.screenshot({ path: 'test-results/golden-path-02-create-form.png' });

    // Step 3: Create queue
    const queueNameInput = page
      .locator('input[name="queueName"], input[placeholder*="queue name" i]')
      .first();
    await queueNameInput.fill(journeyQueueName);

    const visibilityInput = page
      .locator('input[name="visibilityTimeout"], input[placeholder*="visibility" i]')
      .first();
    if (await visibilityInput.isVisible()) {
      await visibilityInput.fill('30');
    }

    const submitButton = page.getByRole('button', { name: /create|submit/i });
    await submitButton.click();

    // Wait for success
    await expect(page.getByText(/success|created/i).first()).toBeVisible({ timeout: 5000 });
    await page.waitForTimeout(500);
    await page.screenshot({ path: 'test-results/golden-path-03-queue-created.png' });

    // Step 4: Navigate to send message
    const sendButton = page.getByRole('button', { name: /send message|new message/i }).or(
      page.getByRole('link', { name: /send message/i })
    );

    if (await sendButton.isVisible()) {
      await sendButton.click();
    } else {
      // Try via navigation menu
      await page.goto('/');
      await page.waitForTimeout(500);
    }

    await page.screenshot({ path: 'test-results/golden-path-04-send-form.png' });

    // Step 5: Send 3 messages
    for (let i = 1; i <= 3; i++) {
      // Select queue
      const queueSelect = page.locator('select[name="queueName"], select[name="queue"]').first();
      const queueInput = page.locator('input[name="queueName"]').first();

      if (await queueSelect.isVisible()) {
        await queueSelect.selectOption(journeyQueueName);
      } else if (await queueInput.isVisible()) {
        await queueInput.fill(journeyQueueName);
      }

      // Type message body
      const messageBodyInput = page
        .locator('textarea[name="messageBody"], textarea[placeholder*="message" i]')
        .first();
      const messageBody = { journey: 'golden-path', messageNumber: i, timestamp: Date.now() };

      if (await messageBodyInput.isVisible()) {
        await messageBodyInput.fill(JSON.stringify(messageBody));
      }

      // Submit
      const sendSubmitButton = page.getByRole('button', { name: /send|submit/i });
      await sendSubmitButton.click();

      // Wait for success
      await expect(page.getByText(/success|sent/i).first()).toBeVisible({ timeout: 5000 });
      await page.waitForTimeout(500);

      if (i === 1) {
        await page.screenshot({ path: 'test-results/golden-path-05-message-sent.png' });
      }
    }

    // Step 6: Navigate to queue detail to see messages
    await page.goto('/');
    const queueLink = page.getByText(journeyQueueName);
    await queueLink.click();

    await page.waitForTimeout(1000);
    await page.screenshot({ path: 'test-results/golden-path-06-queue-detail.png' });

    // Step 7: Verify 3 messages appear
    const messageBrowser = page
      .locator('[data-testid="message-browser"], .message-browser, .messages')
      .first();
    await expect(messageBrowser).toBeVisible({ timeout: 5000 });

    const messageItems = messageBrowser.locator('li, tr, [data-testid="message-item"]');
    await page.waitForTimeout(1000);

    const messageCount = await messageItems.count();
    expect(messageCount).toBeGreaterThanOrEqual(3);

    // Step 8: Browse and inspect a message
    const firstMessage = messageItems.first();

    if (await firstMessage.isVisible()) {
      await firstMessage.click();

      // Wait for message detail
      const messageDetail = page
        .locator('[data-testid="message-detail"], .message-detail, .modal')
        .first();

      if (await messageDetail.isVisible({ timeout: 2000 })) {
        await expect(messageDetail.getByText(/golden-path|messageNumber/i)).toBeVisible();
        await page.screenshot({ path: 'test-results/golden-path-07-message-detail.png' });

        // Close detail modal
        const closeButton = page.getByRole('button', { name: /close|cancel|×/i });
        if (await closeButton.isVisible()) {
          await closeButton.click();
        }
      }
    }

    // Step 9: Navigate back to queue list
    const backButton = page.getByRole('button', { name: /back|close/i }).or(
      page.getByRole('link', { name: /back|queues|home/i })
    );

    if (await backButton.isVisible()) {
      await backButton.click();
    } else {
      await page.goto('/');
    }

    await page.waitForTimeout(500);
    await page.screenshot({ path: 'test-results/golden-path-08-back-to-list.png' });

    // Verify queue still appears in list
    await expect(page.getByText(journeyQueueName)).toBeVisible();

    // Step 10: Delete the queue
    const queueLinkForDelete = page.getByText(journeyQueueName);
    await queueLinkForDelete.click();

    await page.waitForTimeout(500);

    // Find delete button
    const deleteButton = page.getByRole('button', { name: /delete queue|remove queue/i });

    if (await deleteButton.isVisible()) {
      await deleteButton.click();

      // Confirm deletion
      const confirmButton = page.getByRole('button', { name: /confirm|yes|delete/i });

      if (await confirmButton.isVisible({ timeout: 1000 })) {
        await confirmButton.click();
      }

      // Wait for success
      await expect(page.getByText(/deleted|removed|success/i).first()).toBeVisible({
        timeout: 5000,
      });

      await page.waitForTimeout(500);
      await page.screenshot({ path: 'test-results/golden-path-09-queue-deleted.png' });
    } else {
      // Delete via API for cleanup
      await page.request.delete(`http://localhost:3000/api/queues/${journeyQueueName}`);
    }

    // Step 11: Verify removed from list
    await page.goto('/');
    await page.waitForTimeout(1000);

    // Queue should not appear
    const deletedQueueCheck = page.getByText(journeyQueueName);
    const isStillVisible = await deletedQueueCheck.isVisible().catch(() => false);
    expect(isStillVisible).toBe(false);

    await page.screenshot({ path: 'test-results/golden-path-10-cleanup-complete.png' });
  });

  test('should handle queue lifecycle with FIFO queue type', async ({ page }) => {
    const fifoQueueName = 'golden-fifo-queue.fifo';

    // Create FIFO queue
    await page.goto('/');

    const createButton = page.getByRole('button', { name: /create queue|new queue/i });
    await createButton.click();

    const queueNameInput = page.locator('input[name="queueName"]').first();
    await queueNameInput.fill(fifoQueueName);

    // Try to enable FIFO if available
    const fifoCheckbox = page.locator('input[type="checkbox"][name="fifoQueue"]').first();

    if (await fifoCheckbox.isVisible()) {
      await fifoCheckbox.check();
    }

    const submitButton = page.getByRole('button', { name: /create|submit/i });
    await submitButton.click();

    // Wait for success
    await expect(page.getByText(/success|created/i).first()).toBeVisible({ timeout: 5000 });

    // Send messages with group IDs
    for (let i = 1; i <= 2; i++) {
      await page.request.post(`http://localhost:3000/api/queues/${fifoQueueName}/messages`, {
        data: {
          message_body: JSON.stringify({ fifo: true, order: i }),
          message_group_id: 'group-1',
          message_deduplication_id: `dedup-${i}`,
        },
      });
    }

    // Navigate to queue detail
    await page.goto('/');
    const queueLink = page.getByText(fifoQueueName);
    await queueLink.click();

    await page.waitForTimeout(1000);

    // Verify messages appear
    const messageBrowser = page.locator('[data-testid="message-browser"], .message-browser').first();
    await expect(messageBrowser).toBeVisible({ timeout: 5000 });

    // Cleanup
    await page.request.delete(`http://localhost:3000/api/queues/${fifoQueueName}`).catch(() => {});
  });

  test('should handle error recovery during journey', async ({ page }) => {
    // Start journey but introduce intentional error
    await page.goto('/');

    const createButton = page.getByRole('button', { name: /create queue|new queue/i });
    await createButton.click();

    // Try to create queue with empty name (should fail)
    const submitButton = page.getByRole('button', { name: /create|submit/i });
    await submitButton.click();

    // Should show validation error
    await expect(page.getByText(/required|cannot be empty/i).first()).toBeVisible({
      timeout: 3000,
    });

    // Recover: fill in proper name
    const queueNameInput = page.locator('input[name="queueName"]').first();
    await queueNameInput.fill('recovery-test-queue');

    await submitButton.click();

    // Should succeed now
    await expect(page.getByText(/success|created/i).first()).toBeVisible({ timeout: 5000 });

    // Cleanup
    await page.request.delete('http://localhost:3000/api/queues/recovery-test-queue').catch(() => {});
  });
});
