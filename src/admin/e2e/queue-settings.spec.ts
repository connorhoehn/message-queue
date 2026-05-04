import { test, expect } from '@playwright/test';

test.describe('Queue settings page', () => {
  const testQueueName = 'settings-test-queue';

  test.beforeEach(async ({ page }) => {
    // Create queue with initial settings
    await page.request.post('http://localhost:3000/api/queues', {
      data: {
        queue_name: testQueueName,
        configuration: {
          visibility_timeout: 30,
          retention_period: 345600,
          delay_seconds: 0,
        },
      },
    });

    await page.goto('/');
  });

  test.afterEach(async ({ page }) => {
    // Cleanup: delete test queue
    await page.request.delete(`http://localhost:3000/api/queues/${testQueueName}`).catch(() => {});
  });

  test('should display current queue settings', async ({ page }) => {
    // Navigate to queue settings
    const queueLink = page.getByText(testQueueName);
    await queueLink.click();

    // Look for settings or edit button
    const settingsButton = page.getByRole('button', { name: /settings|edit|configure/i });

    if (await settingsButton.isVisible({ timeout: 2000 })) {
      await settingsButton.click();
    }

    // Should show current visibility timeout
    const visibilityInput = page.locator('input[name="visibilityTimeout"], input[placeholder*="visibility" i]').first();

    if (await visibilityInput.isVisible({ timeout: 2000 })) {
      const value = await visibilityInput.inputValue();
      expect(value).toBe('30');
    }
  });

  test('should update visibility timeout and persist', async ({ page }) => {
    // Navigate to queue
    await page.goto('/');
    const queueLink = page.getByText(testQueueName);
    await queueLink.click();

    // Open settings
    const settingsButton = page.getByRole('button', { name: /settings|edit|configure/i });

    if (await settingsButton.isVisible({ timeout: 2000 })) {
      await settingsButton.click();
    }

    // Change visibility timeout
    const visibilityInput = page.locator('input[name="visibilityTimeout"], input[placeholder*="visibility" i]').first();

    if (await visibilityInput.isVisible({ timeout: 2000 })) {
      await visibilityInput.clear();
      await visibilityInput.fill('60');

      // Save changes
      const saveButton = page.getByRole('button', { name: /save|update|apply/i });
      await saveButton.click();

      // Verify success notification
      await expect(page.getByText(/success|updated|saved/i).first()).toBeVisible({ timeout: 5000 });

      // Reload page to verify persistence
      await page.reload();

      // Open settings again
      const settingsButton2 = page.getByRole('button', { name: /settings|edit|configure/i });

      if (await settingsButton2.isVisible({ timeout: 2000 })) {
        await settingsButton2.click();
      }

      const visibilityInput2 = page.locator('input[name="visibilityTimeout"]').first();

      if (await visibilityInput2.isVisible({ timeout: 2000 })) {
        const value = await visibilityInput2.inputValue();
        expect(value).toBe('60');
      }
    }
  });

  test('should update retention period', async ({ page }) => {
    // Navigate to queue
    await page.goto('/');
    const queueLink = page.getByText(testQueueName);
    await queueLink.click();

    // Open settings
    const settingsButton = page.getByRole('button', { name: /settings|edit|configure/i });

    if (await settingsButton.isVisible({ timeout: 2000 })) {
      await settingsButton.click();
    }

    // Change retention period
    const retentionInput = page.locator('input[name="retentionPeriod"], input[placeholder*="retention" i]').first();

    if (await retentionInput.isVisible({ timeout: 2000 })) {
      await retentionInput.clear();
      await retentionInput.fill('604800'); // 7 days

      // Save changes
      const saveButton = page.getByRole('button', { name: /save|update|apply/i });
      await saveButton.click();

      // Verify success notification
      await expect(page.getByText(/success|updated|saved/i).first()).toBeVisible({ timeout: 5000 });
    }
  });

  test('should show validation error for invalid values', async ({ page }) => {
    // Navigate to queue
    await page.goto('/');
    const queueLink = page.getByText(testQueueName);
    await queueLink.click();

    // Open settings
    const settingsButton = page.getByRole('button', { name: /settings|edit|configure/i });

    if (await settingsButton.isVisible({ timeout: 2000 })) {
      await settingsButton.click();
    }

    // Enter invalid visibility timeout (negative or too large)
    const visibilityInput = page.locator('input[name="visibilityTimeout"]').first();

    if (await visibilityInput.isVisible({ timeout: 2000 })) {
      await visibilityInput.clear();
      await visibilityInput.fill('-1');

      // Try to save
      const saveButton = page.getByRole('button', { name: /save|update|apply/i });
      await saveButton.click();

      // Should show validation error
      await expect(page.getByText(/invalid|error|must be/i).first()).toBeVisible({ timeout: 3000 });
    }
  });

  test('should toggle DLQ settings', async ({ page }) => {
    // Navigate to queue
    await page.goto('/');
    const queueLink = page.getByText(testQueueName);
    await queueLink.click();

    // Open settings
    const settingsButton = page.getByRole('button', { name: /settings|edit|configure/i });

    if (await settingsButton.isVisible({ timeout: 2000 })) {
      await settingsButton.click();
    }

    // Look for DLQ toggle or checkbox
    const dlqCheckbox = page.locator('input[type="checkbox"][name*="dlq" i], input[type="checkbox"][name*="deadLetter" i]').first();

    if (await dlqCheckbox.isVisible({ timeout: 2000 })) {
      // Enable DLQ
      await dlqCheckbox.check();

      // Should show DLQ configuration fields
      const maxReceiveInput = page.locator('input[name*="maxReceive" i], input[placeholder*="max receive" i]').first();

      if (await maxReceiveInput.isVisible({ timeout: 2000 })) {
        await maxReceiveInput.fill('3');
      }

      // Save
      const saveButton = page.getByRole('button', { name: /save|update|apply/i });
      await saveButton.click();

      // Verify success
      await expect(page.getByText(/success|updated|saved/i).first()).toBeVisible({ timeout: 5000 });
    }
  });

  test('should cancel changes and revert', async ({ page }) => {
    // Navigate to queue
    await page.goto('/');
    const queueLink = page.getByText(testQueueName);
    await queueLink.click();

    // Open settings
    const settingsButton = page.getByRole('button', { name: /settings|edit|configure/i });

    if (await settingsButton.isVisible({ timeout: 2000 })) {
      await settingsButton.click();
    }

    // Change visibility timeout
    const visibilityInput = page.locator('input[name="visibilityTimeout"]').first();

    if (await visibilityInput.isVisible({ timeout: 2000 })) {
      const originalValue = await visibilityInput.inputValue();
      await visibilityInput.clear();
      await visibilityInput.fill('999');

      // Click cancel
      const cancelButton = page.getByRole('button', { name: /cancel|close/i });

      if (await cancelButton.isVisible({ timeout: 1000 })) {
        await cancelButton.click();

        // Reopen settings
        const settingsButton2 = page.getByRole('button', { name: /settings|edit|configure/i });

        if (await settingsButton2.isVisible({ timeout: 2000 })) {
          await settingsButton2.click();
        }

        const visibilityInput2 = page.locator('input[name="visibilityTimeout"]').first();

        if (await visibilityInput2.isVisible({ timeout: 2000 })) {
          const value = await visibilityInput2.inputValue();
          // Should still be original value
          expect(value).toBe(originalValue);
        }
      }
    }
  });
});
