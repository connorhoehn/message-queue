import { test, expect } from '@playwright/test';

test.describe('Queue Management', () => {
  test('create queue via UI and verify in list', async ({ page }) => {
    await page.goto('/queues');

    // Navigate to create queue form
    await page.click('a[href="/queues/create"]');
    await expect(page).toHaveURL('/queues/create');

    // Fill out queue creation form
    const queueName = `test-queue-${Date.now()}`;
    await page.fill('input[name="queueName"]', queueName);
    await page.fill('input[name="visibilityTimeout"]', '30');
    await page.fill('input[name="retentionPeriod"]', '345600');

    // Submit form
    await page.click('button[type="submit"]');

    // Wait for redirect to queue list
    await page.waitForURL('/queues', { timeout: 5000 });

    // Verify queue appears in list
    await expect(page.locator(`text=${queueName}`)).toBeVisible({ timeout: 10000 });
  });

  test('send message and verify in browser', async ({ page }) => {
    // First create a queue
    const queueName = `msg-test-${Date.now()}`;
    await page.goto('/queues/create');
    await page.fill('input[name="queueName"]', queueName);
    await page.click('button[type="submit"]');
    await page.waitForURL('/queues');

    // Navigate to queue detail
    await page.click(`text=${queueName}`);
    await page.waitForURL(`/queues/${queueName}`);

    // Send a message
    const messageBody = `Test message ${Date.now()}`;
    await page.fill('textarea[name="messageBody"]', messageBody);
    await page.click('button:has-text("Send Message")');

    // Wait for success notification
    await expect(page.locator('text=Message sent')).toBeVisible({ timeout: 5000 });

    // Verify message appears in browser
    await page.click('button:has-text("Browse Messages")');
    await expect(page.locator(`text=${messageBody}`)).toBeVisible({ timeout: 5000 });
  });

  test('purge queue and verify empty', async ({ page }) => {
    // Create queue and send messages
    const queueName = `purge-test-${Date.now()}`;
    await page.goto('/queues/create');
    await page.fill('input[name="queueName"]', queueName);
    await page.click('button[type="submit"]');
    await page.waitForURL('/queues');

    await page.click(`text=${queueName}`);
    await page.waitForURL(`/queues/${queueName}`);

    // Send a test message
    await page.fill('textarea[name="messageBody"]', 'Message to purge');
    await page.click('button:has-text("Send Message")');
    await page.waitForTimeout(1000);

    // Purge queue
    await page.click('button:has-text("Purge Queue")');

    // Confirm purge in dialog
    await page.click('button:has-text("Confirm")');

    // Verify queue is empty
    await expect(page.locator('text=Queue is empty')).toBeVisible({ timeout: 5000 });
  });

  test('DLQ redrive flow', async ({ page }) => {
    // Create main queue and DLQ
    const mainQueue = `main-${Date.now()}`;
    const dlqName = `${mainQueue}-dlq`;

    // Create DLQ first
    await page.goto('/queues/create');
    await page.fill('input[name="queueName"]', dlqName);
    await page.click('button[type="submit"]');
    await page.waitForURL('/queues');

    // Create main queue with DLQ config
    await page.goto('/queues/create');
    await page.fill('input[name="queueName"]', mainQueue);
    await page.fill('input[name="deadLetterQueue"]', dlqName);
    await page.fill('input[name="maxReceiveCount"]', '2');
    await page.click('button[type="submit"]');
    await page.waitForURL('/queues');

    // Navigate to DLQ manager
    await page.goto('/dlq');

    // Select the DLQ
    await page.selectOption('select[name="dlqName"]', dlqName);

    // Redrive messages back to source
    await page.click('button:has-text("Redrive to Source")');

    // Verify redrive started
    await expect(page.locator('text=Redrive in progress')).toBeVisible({ timeout: 5000 });
  });
});
