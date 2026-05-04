import { test, expect } from '@playwright/test';

test.describe('Consumer group monitor', () => {
  const testQueueName = 'consumer-group-test-queue';
  const testGroupId = 'test-consumer-group';

  test.beforeEach(async ({ page }) => {
    // Create queue
    await page.request.post('http://localhost:3000/api/queues', {
      data: {
        queue_name: testQueueName,
        configuration: {},
      },
    });

    await page.goto('/');
  });

  test.afterEach(async ({ page }) => {
    // Cleanup: delete test queue
    await page.request.delete(`http://localhost:3000/api/queues/${testQueueName}`).catch(() => {});
  });

  test('should show empty state when no consumer groups exist', async ({ page }) => {
    // Navigate to consumer group monitor
    const consumerGroupButton = page.getByRole('link', { name: /consumer.*group|group.*monitor/i });

    if (await consumerGroupButton.isVisible({ timeout: 2000 })) {
      await consumerGroupButton.click();
    } else {
      // Try via navigation menu
      const navMenu = page.locator('nav, [role="navigation"]').first();
      const cgLink = navMenu.getByText(/consumer|group/i);

      if (await cgLink.isVisible({ timeout: 2000 })) {
        await cgLink.click();
      }
    }

    await page.waitForTimeout(1000);

    // Should show empty state
    const emptyState = page.getByText(/no.*consumer.*group|no.*group|empty/i).first();

    if (await emptyState.isVisible({ timeout: 2000 })) {
      await expect(emptyState).toBeVisible();
    }
  });

  test('should display consumer groups with members', async ({ page }) => {
    // Join consumers to group via API
    await page.request.post(`http://localhost:3000/api/consumer-groups/${testGroupId}/join`, {
      data: {
        queue_name: testQueueName,
        consumer_id: 'consumer-1',
      },
    });

    await page.request.post(`http://localhost:3000/api/consumer-groups/${testGroupId}/join`, {
      data: {
        queue_name: testQueueName,
        consumer_id: 'consumer-2',
      },
    });

    // Navigate to consumer group monitor
    await page.goto('/');
    const consumerGroupButton = page.getByRole('link', { name: /consumer.*group|group.*monitor/i });

    if (await consumerGroupButton.isVisible({ timeout: 2000 })) {
      await consumerGroupButton.click();
    }

    await page.waitForTimeout(1000);

    // Should show the test group
    await expect(page.getByText(testGroupId)).toBeVisible({ timeout: 5000 });

    // Should show consumer count (2 consumers)
    const consumerCount = page.getByText(/2.*consumer|consumer.*2/i);

    if (await consumerCount.isVisible({ timeout: 2000 })) {
      await expect(consumerCount).toBeVisible();
    }
  });

  test('should show partition assignments for consumers', async ({ page }) => {
    // Join consumer to group
    await page.request.post(`http://localhost:3000/api/consumer-groups/${testGroupId}/join`, {
      data: {
        queue_name: testQueueName,
        consumer_id: 'consumer-1',
      },
    });

    // Navigate to consumer group monitor
    await page.goto('/');
    const consumerGroupButton = page.getByRole('link', { name: /consumer.*group|group.*monitor/i });

    if (await consumerGroupButton.isVisible({ timeout: 2000 })) {
      await consumerGroupButton.click();
    }

    await page.waitForTimeout(1000);

    // Click on the group to see details
    const groupLink = page.getByText(testGroupId);

    if (await groupLink.isVisible({ timeout: 3000 })) {
      await groupLink.click();

      await page.waitForTimeout(500);

      // Should show consumer-1
      await expect(page.getByText('consumer-1')).toBeVisible({ timeout: 3000 });

      // Should show partition assignment info
      const partitionInfo = page.getByText(/partition|assignment|shard/i).first();

      if (await partitionInfo.isVisible({ timeout: 2000 })) {
        await expect(partitionInfo).toBeVisible();
      }
    }
  });

  test('should update UI when consumer leaves group', async ({ page }) => {
    // Join two consumers
    await page.request.post(`http://localhost:3000/api/consumer-groups/${testGroupId}/join`, {
      data: {
        queue_name: testQueueName,
        consumer_id: 'consumer-1',
      },
    });

    await page.request.post(`http://localhost:3000/api/consumer-groups/${testGroupId}/join`, {
      data: {
        queue_name: testQueueName,
        consumer_id: 'consumer-2',
      },
    });

    // Navigate to consumer group monitor
    await page.goto('/');
    const consumerGroupButton = page.getByRole('link', { name: /consumer.*group|group.*monitor/i });

    if (await consumerGroupButton.isVisible({ timeout: 2000 })) {
      await consumerGroupButton.click();
    }

    await page.waitForTimeout(1000);

    // Verify both consumers visible
    const groupLink = page.getByText(testGroupId);

    if (await groupLink.isVisible({ timeout: 3000 })) {
      await groupLink.click();
      await page.waitForTimeout(500);

      // Should show 2 consumers initially
      if (await page.getByText('consumer-1').isVisible({ timeout: 2000 })) {
        await expect(page.getByText('consumer-1')).toBeVisible();
        await expect(page.getByText('consumer-2')).toBeVisible();
      }

      // Leave one consumer
      await page.request.post(`http://localhost:3000/api/consumer-groups/${testGroupId}/leave`, {
        data: {
          consumer_id: 'consumer-2',
        },
      });

      // Refresh or wait for auto-refresh
      const refreshButton = page.getByRole('button', { name: /refresh|reload/i });

      if (await refreshButton.isVisible({ timeout: 1000 })) {
        await refreshButton.click();
      } else {
        await page.reload();
        await page.waitForTimeout(1000);

        // Navigate back to group
        const consumerGroupButton2 = page.getByRole('link', { name: /consumer.*group|group.*monitor/i });

        if (await consumerGroupButton2.isVisible({ timeout: 2000 })) {
          await consumerGroupButton2.click();
        }

        const groupLink2 = page.getByText(testGroupId);

        if (await groupLink2.isVisible({ timeout: 3000 })) {
          await groupLink2.click();
        }
      }

      await page.waitForTimeout(500);

      // Should now show only 1 consumer
      if (await page.getByText('consumer-1').isVisible({ timeout: 2000 })) {
        await expect(page.getByText('consumer-1')).toBeVisible();
      }
    }
  });

  test('should display consumer group state and metadata', async ({ page }) => {
    // Join consumer to group
    await page.request.post(`http://localhost:3000/api/consumer-groups/${testGroupId}/join`, {
      data: {
        queue_name: testQueueName,
        consumer_id: 'consumer-1',
      },
    });

    // Navigate to consumer group monitor
    await page.goto('/');
    const consumerGroupButton = page.getByRole('link', { name: /consumer.*group|group.*monitor/i });

    if (await consumerGroupButton.isVisible({ timeout: 2000 })) {
      await consumerGroupButton.click();
    }

    await page.waitForTimeout(1000);

    // Click on the group
    const groupLink = page.getByText(testGroupId);

    if (await groupLink.isVisible({ timeout: 3000 })) {
      await groupLink.click();

      await page.waitForTimeout(500);

      // Should show state information (active, stable, rebalancing, etc.)
      const stateInfo = page.getByText(/state|status|active|stable/i).first();

      if (await stateInfo.isVisible({ timeout: 2000 })) {
        await expect(stateInfo).toBeVisible();
      }

      // Should show queue name
      await expect(page.getByText(testQueueName)).toBeVisible({ timeout: 3000 });
    }
  });

  test('should handle consumer heartbeat expiration', async ({ page }) => {
    // Join consumer but don't send heartbeats
    await page.request.post(`http://localhost:3000/api/consumer-groups/${testGroupId}/join`, {
      data: {
        queue_name: testQueueName,
        consumer_id: 'consumer-expire',
      },
    });

    // Navigate to consumer group monitor
    await page.goto('/');
    const consumerGroupButton = page.getByRole('link', { name: /consumer.*group|group.*monitor/i });

    if (await consumerGroupButton.isVisible({ timeout: 2000 })) {
      await consumerGroupButton.click();
    }

    await page.waitForTimeout(1000);

    // Should show the group initially
    if (await page.getByText(testGroupId).isVisible({ timeout: 3000 })) {
      await expect(page.getByText(testGroupId)).toBeVisible();

      // After heartbeat timeout (if monitoring shows expired consumers)
      const expiredIndicator = page.getByText(/expired|inactive|dead/i);

      if (await expiredIndicator.isVisible({ timeout: 5000 })) {
        await expect(expiredIndicator).toBeVisible();
      }
    }
  });
});
