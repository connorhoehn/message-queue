import { test, expect } from '@playwright/test';

test.describe('Create queue via UI', () => {
  test.beforeEach(async ({ page }) => {
    await page.goto('/');
  });

  test('should create queue and see it in list', async ({ page }) => {
    // Navigate to queue creation form
    const createButton = page.getByRole('button', { name: /create queue|new queue/i });
    await createButton.click();

    // Fill in queue name
    const queueNameInput = page.locator('input[name="queueName"], input[placeholder*="queue name" i]').first();
    await queueNameInput.fill('test-queue-e2e');

    // Set visibility timeout
    const visibilityInput = page.locator('input[name="visibilityTimeout"], input[placeholder*="visibility" i]').first();
    if (await visibilityInput.isVisible()) {
      await visibilityInput.fill('30');
    }

    // Set retention period
    const retentionInput = page.locator('input[name="retentionPeriod"], input[placeholder*="retention" i]').first();
    if (await retentionInput.isVisible()) {
      await retentionInput.fill('345600');
    }

    // Submit form
    const submitButton = page.getByRole('button', { name: /create|submit/i });
    await submitButton.click();

    // Verify success notification
    await expect(page.getByText(/success|created/i).first()).toBeVisible({ timeout: 5000 });

    // Should redirect to queue list or show queue in list
    await page.waitForTimeout(500);

    // Verify new queue appears in list
    const queueList = page.locator('[data-testid="queue-list"], .queue-list').first();
    await expect(queueList.getByText('test-queue-e2e')).toBeVisible({ timeout: 5000 });
  });

  test('should show error with empty queue name', async ({ page }) => {
    // Navigate to queue creation form
    const createButton = page.getByRole('button', { name: /create queue|new queue/i });
    await createButton.click();

    // Submit without filling queue name
    const submitButton = page.getByRole('button', { name: /create|submit/i });
    await submitButton.click();

    // Should show validation error
    await expect(page.getByText(/required|name is required|cannot be empty/i).first()).toBeVisible();
  });

  test('should show error for duplicate queue name', async ({ page }) => {
    // Create first queue via API
    await page.request.post('http://localhost:3000/api/queues', {
      data: {
        queue_name: 'duplicate-queue-test',
        configuration: {},
      },
    });

    // Try to create same queue via UI
    const createButton = page.getByRole('button', { name: /create queue|new queue/i });
    await createButton.click();

    const queueNameInput = page.locator('input[name="queueName"], input[placeholder*="queue name" i]').first();
    await queueNameInput.fill('duplicate-queue-test');

    const submitButton = page.getByRole('button', { name: /create|submit/i });
    await submitButton.click();

    // Should show duplicate error
    await expect(page.getByText(/already exists|duplicate/i).first()).toBeVisible({ timeout: 5000 });
  });
});
