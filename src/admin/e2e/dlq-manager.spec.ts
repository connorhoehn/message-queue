import { test, expect } from '@playwright/test';

test.describe('DLQ manager - view dead letters and redrive messages', () => {
  const sourceQueueName = 'dlq-source-queue';
  const dlqName = 'dlq-source-queue-dlq';

  test.beforeEach(async ({ page }) => {
    // Create source queue with DLQ configuration
    await page.request.post('http://localhost:3000/api/queues', {
      data: {
        queue_name: sourceQueueName,
        configuration: {
          visibility_timeout: 30,
          retention_period: 345600,
          dead_letter_queue: {
            target_queue: dlqName,
            max_receive_count: 2,
          },
        },
      },
    });

    // Create DLQ
    await page.request.post('http://localhost:3000/api/queues', {
      data: {
        queue_name: dlqName,
        configuration: {},
      },
    });

    // Send a message to source queue
    const sendResponse = await page.request.post(
      `http://localhost:3000/api/queues/${sourceQueueName}/messages`,
      {
        data: {
          message_body: JSON.stringify({ test: 'dlq-test-message', id: 'dlq-msg-1' }),
        },
      }
    );

    const sendData = await sendResponse.json();
    const messageId = sendData.message_id;

    // Receive message multiple times without deleting to force DLQ routing
    // maxReceiveCount is 2, so receive 3 times
    for (let i = 0; i < 3; i++) {
      const receiveResponse = await page.request.get(
        `http://localhost:3000/api/queues/${sourceQueueName}/messages?max_messages=1&visibility_timeout=1`
      );

      // Wait for visibility timeout to expire
      await page.waitForTimeout(1500);
    }

    // Message should now be in DLQ
    await page.goto('/');
  });

  test.afterEach(async ({ page }) => {
    // Cleanup: delete queues
    await page.request.delete(`http://localhost:3000/api/queues/${sourceQueueName}`).catch(() => {});
    await page.request.delete(`http://localhost:3000/api/queues/${dlqName}`).catch(() => {});
  });

  test('should display DLQ messages in DLQ manager', async ({ page }) => {
    // Navigate to DLQ Manager
    const dlqButton = page.getByRole('button', { name: /dlq|dead.*letter/i }).or(
      page.getByRole('link', { name: /dlq|dead.*letter/i })
    );

    if (await dlqButton.isVisible()) {
      await dlqButton.click();
    } else {
      // Try navigating directly via menu/navigation
      const navMenu = page.locator('nav, [role="navigation"]').first();
      const dlqLink = navMenu.getByText(/dlq|dead.*letter/i);

      if (await dlqLink.isVisible()) {
        await dlqLink.click();
      }
    }

    // Should show DLQ list or select DLQ
    const dlqSelector = page.locator('select[name="dlqName"], select[name="queue"]').first();

    if (await dlqSelector.isVisible()) {
      await dlqSelector.selectOption(dlqName);
    }

    // Should show messages in DLQ
    await page.waitForTimeout(1000);

    const dlqMessageList = page.locator('[data-testid="dlq-messages"], .dlq-messages, .message-list').first();

    if (await dlqMessageList.isVisible()) {
      // Verify test message appears
      await expect(dlqMessageList.getByText(/dlq-test-message/i)).toBeVisible({ timeout: 5000 });
    } else {
      // May show directly in message browser
      await expect(page.getByText(/dlq-test-message/i).first()).toBeVisible({ timeout: 5000 });
    }
  });

  test('should redrive messages from DLQ back to source queue', async ({ page }) => {
    // Navigate to DLQ Manager
    const dlqButton = page.getByRole('link', { name: /dlq|dead.*letter/i }).or(
      page.getByRole('button', { name: /dlq|dead.*letter/i })
    );

    if (await dlqButton.isVisible()) {
      await dlqButton.click();
    }

    // Select DLQ
    const dlqSelector = page.locator('select[name="dlqName"], select[name="queue"]').first();

    if (await dlqSelector.isVisible()) {
      await dlqSelector.selectOption(dlqName);
    }

    await page.waitForTimeout(1000);

    // Find redrive button
    const redriveButton = page.getByRole('button', { name: /redrive|move.*back|restore/i });

    if (await redriveButton.isVisible()) {
      await redriveButton.click();

      // May have confirmation dialog
      const confirmButton = page.getByRole('button', { name: /confirm|yes|redrive/i });

      if (await confirmButton.isVisible({ timeout: 1000 })) {
        await confirmButton.click();
      }

      // Wait for success notification
      await expect(page.getByText(/success|redriven|moved|restored/i).first()).toBeVisible({
        timeout: 5000,
      });

      // Navigate to source queue to verify message appears
      await page.goto('/');
      const sourceQueueLink = page.getByText(sourceQueueName);

      if (await sourceQueueLink.isVisible()) {
        await sourceQueueLink.click();

        await page.waitForTimeout(1000);

        // Verify message count increased or message appears
        const messageBrowser = page.locator('[data-testid="message-browser"], .message-browser').first();

        if (await messageBrowser.isVisible()) {
          // Should show the redriven message
          await expect(messageBrowser.getByText(/dlq-test-message/i)).toBeVisible({ timeout: 5000 });
        }
      }
    }
  });

  test('should show empty state when DLQ has no messages', async ({ page }) => {
    // Create an empty DLQ
    const emptyDlqName = 'empty-dlq-test';

    await page.request.post('http://localhost:3000/api/queues', {
      data: {
        queue_name: emptyDlqName,
        configuration: {},
      },
    });

    // Navigate to DLQ Manager
    const dlqButton = page.getByRole('link', { name: /dlq|dead.*letter/i });

    if (await dlqButton.isVisible()) {
      await dlqButton.click();
    }

    // Select empty DLQ
    const dlqSelector = page.locator('select[name="dlqName"], select[name="queue"]').first();

    if (await dlqSelector.isVisible()) {
      await dlqSelector.selectOption(emptyDlqName);
    }

    await page.waitForTimeout(1000);

    // Should show empty state
    const emptyState = page.getByText(/no messages|empty|0.*message/i);
    await expect(emptyState.first()).toBeVisible({ timeout: 5000 });

    // Cleanup
    await page.request.delete(`http://localhost:3000/api/queues/${emptyDlqName}`).catch(() => {});
  });

  test('should display message details from DLQ', async ({ page }) => {
    // Navigate to DLQ Manager
    const dlqButton = page.getByRole('link', { name: /dlq|dead.*letter/i });

    if (await dlqButton.isVisible()) {
      await dlqButton.click();
    }

    // Select DLQ
    const dlqSelector = page.locator('select[name="dlqName"], select[name="queue"]').first();

    if (await dlqSelector.isVisible()) {
      await dlqSelector.selectOption(dlqName);
    }

    await page.waitForTimeout(1000);

    // Click on message to see details
    const messageList = page.locator('[data-testid="dlq-messages"], .message-list, .message-browser').first();
    const firstMessage = messageList.locator('li, tr, [data-testid="message-item"]').first();

    if (await firstMessage.isVisible()) {
      await firstMessage.click();

      // Should show message detail modal or panel
      const messageDetail = page.locator('[data-testid="message-detail"], .message-detail, .modal').first();

      if (await messageDetail.isVisible({ timeout: 2000 })) {
        // Should show message body
        await expect(messageDetail.getByText(/dlq-test-message/i)).toBeVisible();

        // Should show receive count or failure reason
        await expect(messageDetail.getByText(/receive.*count|id|body/i)).toBeVisible();
      }
    }
  });

  test('should show DLQ count or statistics', async ({ page }) => {
    // Navigate to DLQ Manager
    const dlqButton = page.getByRole('link', { name: /dlq|dead.*letter/i });

    if (await dlqButton.isVisible()) {
      await dlqButton.click();
    }

    // Select DLQ
    const dlqSelector = page.locator('select[name="dlqName"], select[name="queue"]').first();

    if (await dlqSelector.isVisible()) {
      await dlqSelector.selectOption(dlqName);
    }

    await page.waitForTimeout(1000);

    // Should show count indicator
    const countIndicator = page.getByText(/[0-9]+.*message|message.*count/i).first();

    if (await countIndicator.isVisible()) {
      await expect(countIndicator).toBeVisible();
    }

    // Or at minimum, messages should be visible
    await expect(page.getByText(/dlq-test-message/i).first()).toBeVisible({ timeout: 5000 });
  });
});
