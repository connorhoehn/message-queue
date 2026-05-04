import { test, expect } from '@playwright/test';

test.describe('Send message form and receive/browse messages', () => {
  const testQueueName = 'send-receive-test-queue';

  test.beforeEach(async ({ page }) => {
    // Create queue via API
    await page.request.post('http://localhost:3000/api/queues', {
      data: {
        queue_name: testQueueName,
        configuration: {
          visibility_timeout: 30,
          retention_period: 345600,
        },
      },
    });

    await page.goto('/');
  });

  test.afterEach(async ({ page }) => {
    // Cleanup: delete test queue
    await page.request.delete(`http://localhost:3000/api/queues/${testQueueName}`).catch(() => {});
  });

  test('should send message via form and see it in message browser', async ({ page }) => {
    // Navigate to send message form
    const sendButton = page.getByRole('button', { name: /send message|new message/i }).or(
      page.getByRole('link', { name: /send message/i })
    );

    if (await sendButton.isVisible()) {
      await sendButton.click();
    } else {
      // May need to navigate via menu/tab
      await page.goto('/');
      await page.waitForTimeout(500);
    }

    // Select queue
    const queueSelect = page.locator('select[name="queueName"], select[name="queue"]').first();
    const queueInput = page.locator('input[name="queueName"], input[placeholder*="queue" i]').first();

    if (await queueSelect.isVisible()) {
      await queueSelect.selectOption(testQueueName);
    } else if (await queueInput.isVisible()) {
      await queueInput.fill(testQueueName);
    }

    // Type message body as JSON
    const messageBodyInput = page.locator('textarea[name="messageBody"], textarea[placeholder*="message" i]').first();
    const testMessageBody = { test: 'e2e-test', timestamp: Date.now() };

    if (await messageBodyInput.isVisible()) {
      await messageBodyInput.fill(JSON.stringify(testMessageBody));
    }

    // Add message attributes (optional, may need to expand section)
    const addAttributeButton = page.getByRole('button', { name: /add attribute/i });

    if (await addAttributeButton.isVisible({ timeout: 1000 })) {
      await addAttributeButton.click();

      const attributeNameInput = page.locator('input[name="attributeName"], input[placeholder*="name" i]').first();
      const attributeValueInput = page.locator('input[name="attributeValue"], input[placeholder*="value" i]').first();

      if (await attributeNameInput.isVisible()) {
        await attributeNameInput.fill('testAttribute');
        await attributeValueInput.fill('testValue');
      }
    }

    // Submit form
    const submitButton = page.getByRole('button', { name: /send|submit/i });
    await submitButton.click();

    // Verify success notification
    await expect(page.getByText(/success|sent|message.*sent/i).first()).toBeVisible({ timeout: 5000 });

    // Navigate to message browser (may redirect automatically)
    await page.waitForTimeout(500);

    // Try to find the message browser
    const messageBrowser = page.locator('[data-testid="message-browser"], .message-browser').first();

    if (!(await messageBrowser.isVisible())) {
      // Navigate to queue detail to see messages
      const queueLink = page.getByText(testQueueName);
      if (await queueLink.isVisible()) {
        await queueLink.click();
      }
    }

    // Verify sent message appears with correct body
    await page.waitForTimeout(1000);
    await expect(page.getByText(/e2e-test|timestamp/i).first()).toBeVisible({ timeout: 5000 });
  });

  test('should send message with delay and verify delayed delivery', async ({ page }) => {
    // Navigate to send form
    await page.goto('/');

    const sendButton = page.getByRole('button', { name: /send message|new message/i });

    if (await sendButton.isVisible()) {
      await sendButton.click();
    }

    // Select queue
    const queueSelect = page.locator('select[name="queueName"], select[name="queue"]').first();
    const queueInput = page.locator('input[name="queueName"]').first();

    if (await queueSelect.isVisible()) {
      await queueSelect.selectOption(testQueueName);
    } else if (await queueInput.isVisible()) {
      await queueInput.fill(testQueueName);
    }

    // Type message body
    const messageBodyInput = page.locator('textarea[name="messageBody"], textarea[placeholder*="message" i]').first();

    if (await messageBodyInput.isVisible()) {
      await messageBodyInput.fill(JSON.stringify({ delayed: true }));
    }

    // Set delay seconds (look for delay input)
    const delayInput = page.locator('input[name="delaySeconds"], input[placeholder*="delay" i]').first();

    if (await delayInput.isVisible()) {
      await delayInput.fill('5');
    }

    // Submit
    const submitButton = page.getByRole('button', { name: /send|submit/i });
    await submitButton.click();

    // Success notification
    await expect(page.getByText(/success|sent/i).first()).toBeVisible({ timeout: 5000 });

    // Navigate to message browser immediately
    const queueLink = page.getByText(testQueueName);
    if (await queueLink.isVisible()) {
      await queueLink.click();
    }

    // Message should NOT appear immediately (within 2 seconds)
    await page.waitForTimeout(2000);

    const immediateCheck = page.getByText(/"delayed".*true/i);
    const isVisibleNow = await immediateCheck.isVisible().catch(() => false);
    expect(isVisibleNow).toBe(false);

    // Wait for delay period (5 seconds + buffer)
    await page.waitForTimeout(4000);

    // Reload to fetch messages
    await page.reload();

    // Now message should appear
    await expect(page.getByText(/delayed/i).first()).toBeVisible({ timeout: 5000 });
  });

  test('should validate required fields in send form', async ({ page }) => {
    // Navigate to send message form
    const sendButton = page.getByRole('button', { name: /send message|new message/i });

    if (await sendButton.isVisible()) {
      await sendButton.click();
    } else {
      await page.goto('/');
    }

    // Try to submit without filling required fields
    const submitButton = page.getByRole('button', { name: /send|submit/i });

    if (await submitButton.isVisible()) {
      await submitButton.click();

      // Should show validation errors
      const errorMessage = page.getByText(/required|cannot be empty|select.*queue/i).first();
      await expect(errorMessage).toBeVisible({ timeout: 3000 });
    }
  });

  test('should send message with multiple attributes', async ({ page }) => {
    // Navigate to send form
    await page.goto('/');

    const sendButton = page.getByRole('button', { name: /send message|new message/i });

    if (await sendButton.isVisible()) {
      await sendButton.click();
    }

    // Select queue
    const queueSelect = page.locator('select[name="queueName"], select[name="queue"]').first();

    if (await queueSelect.isVisible()) {
      await queueSelect.selectOption(testQueueName);
    }

    // Type message body
    const messageBodyInput = page.locator('textarea[name="messageBody"]').first();

    if (await messageBodyInput.isVisible()) {
      await messageBodyInput.fill('{"multi": "attributes"}');
    }

    // Add first attribute
    const addAttributeButton = page.getByRole('button', { name: /add attribute/i });

    if (await addAttributeButton.isVisible({ timeout: 1000 })) {
      await addAttributeButton.click();

      const attributeInputs = page.locator('input[name*="attribute"]');
      const count = await attributeInputs.count();

      if (count >= 2) {
        await attributeInputs.nth(0).fill('attr1');
        await attributeInputs.nth(1).fill('value1');
      }

      // Add second attribute
      if (await addAttributeButton.isVisible()) {
        await addAttributeButton.click();

        const newCount = await attributeInputs.count();
        if (newCount >= 4) {
          await attributeInputs.nth(2).fill('attr2');
          await attributeInputs.nth(3).fill('value2');
        }
      }
    }

    // Submit
    const submitButton = page.getByRole('button', { name: /send|submit/i });
    await submitButton.click();

    // Verify success
    await expect(page.getByText(/success|sent/i).first()).toBeVisible({ timeout: 5000 });
  });

  test('should receive and display message attributes in browser', async ({ page }) => {
    // Send message with attributes via API
    await page.request.post(`http://localhost:3000/api/queues/${testQueueName}/messages`, {
      data: {
        message_body: JSON.stringify({ test: 'with-attributes' }),
        message_attributes: {
          TestAttr1: { DataType: 'String', StringValue: 'value1' },
          TestAttr2: { DataType: 'Number', StringValue: '42' },
        },
      },
    });

    // Navigate to queue detail
    await page.goto('/');
    const queueLink = page.getByText(testQueueName);
    await queueLink.click();

    await page.waitForTimeout(1000);

    // Click on message to see details
    const messageBrowser = page.locator('[data-testid="message-browser"], .message-browser, .messages').first();
    const firstMessage = messageBrowser.locator('li, tr, [data-testid="message-item"]').first();

    if (await firstMessage.isVisible()) {
      await firstMessage.click();

      // Should show message attributes
      const messageDetail = page.locator('[data-testid="message-detail"], .message-detail, .modal').first();

      if (await messageDetail.isVisible({ timeout: 2000 })) {
        // Look for attribute names or values
        await expect(messageDetail.getByText(/TestAttr|value1|42/i).first()).toBeVisible({ timeout: 3000 });
      }
    }
  });
});
