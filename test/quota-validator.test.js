import { test } from 'node:test';
import assert from 'node:assert/strict';
import { QuotaValidator } from '../src/quota-validator.js';

test('多分区共享同一 tenant 配额，超限请求被记录', () => {
  const v = new QuotaValidator({ windowMs: 1000 });
  v.setQuota('t1', 1000);

  const r1 = v.submit({ producerId: 'p1', tenant: 't1', partition: 0, bytes: 600, at: 0, requestId: 'r1' });
  const r2 = v.submit({ producerId: 'p1', tenant: 't1', partition: 1, bytes: 300, at: 10, requestId: 'r2' });
  const r3 = v.submit({ producerId: 'p1', tenant: 't1', partition: 2, bytes: 200, at: 20, requestId: 'r3' });

  assert.equal(r1.status, 'accepted');
  assert.equal(r1.allowedBytes, 600);
  assert.equal(r2.status, 'accepted');
  assert.equal(r2.allowedBytes, 300);
  assert.equal(r3.status, 'over-limit');
  assert.equal(r3.allowedBytes, 100);

  const report = v.report('t1', 30);
  assert.equal(report.overLimitRequests.length, 1);
  assert.equal(report.overLimitRequests[0].requestId, 'r3');
  assert.equal(report.usedBytesInWindow, 1000);
  assert.equal(report.cumulativeRateBytesPerSec, 1000);
});

test('不同 tenant 的配额互相独立', () => {
  const v = new QuotaValidator({ windowMs: 1000 });
  v.setQuota('t1', 100);
  v.setQuota('t2', 100);

  v.submit({ producerId: 'p1', tenant: 't1', partition: 0, bytes: 100, at: 0, requestId: 'a' });
  const other = v.submit({ producerId: 'p2', tenant: 't2', partition: 0, bytes: 100, at: 0, requestId: 'b' });

  assert.equal(other.status, 'accepted');
  assert.equal(other.allowedBytes, 100);
});

test('配额窗口重置后配额释放，请求恢复允许写入', () => {
  const v = new QuotaValidator({ windowMs: 1000 });
  v.setQuota('t1', 500);

  v.submit({ producerId: 'p1', tenant: 't1', partition: 0, bytes: 500, at: 0, requestId: 'r1' });
  const blocked = v.submit({ producerId: 'p1', tenant: 't1', partition: 0, bytes: 100, at: 500, requestId: 'r2' });
  assert.equal(blocked.allowedBytes, 0);
  assert.equal(blocked.status, 'over-limit');

  assert.equal(v.recovery('t1', 500).recovered, false);
  assert.equal(v.recovery('t1', 1000).recovered, true);

  const after = v.submit({ producerId: 'p1', tenant: 't1', partition: 0, bytes: 100, at: 1000, requestId: 'r3' });
  assert.equal(after.status, 'accepted');
  assert.equal(after.allowedBytes, 100);
});

test('throttle time 内请求被拒绝，throttle 过期后恢复', () => {
  const v = new QuotaValidator({ windowMs: 1000 });
  v.setQuota('t1', 1000);

  v.submit({ producerId: 'p1', tenant: 't1', partition: 0, bytes: 100, at: 0, requestId: 'r1' });
  v.applyBrokerFeedback({ tenant: 't1', partition: 0, requestId: 'r1', throttleTimeMs: 500, respondedAt: 100, requestAt: 0 });

  const during = v.submit({ producerId: 'p1', tenant: 't1', partition: 1, bytes: 100, at: 300, requestId: 'r2' });
  assert.equal(during.status, 'throttled');
  assert.equal(during.retryAfterMs, 300);

  const recovery = v.recovery('t1', 300);
  assert.equal(recovery.recovered, false);
  assert.ok(recovery.conditions.some((c) => c.startsWith('throttle-expires-at-600')));

  const after = v.submit({ producerId: 'p1', tenant: 't1', partition: 1, bytes: 100, at: 600, requestId: 'r3' });
  assert.equal(after.status, 'accepted');
});

test('旧响应晚到不会回退或覆盖更新的 throttle 状态', () => {
  const v = new QuotaValidator({ windowMs: 1000 });
  v.setQuota('t1', 1000);

  const newer = v.applyBrokerFeedback({ tenant: 't1', partition: 0, requestId: 'r2', throttleTimeMs: 800, respondedAt: 200, requestAt: 100 });
  assert.equal(newer.applied, true);
  assert.equal(newer.throttleUntil, 1000);

  const stale = v.applyBrokerFeedback({ tenant: 't1', partition: 1, requestId: 'r1', throttleTimeMs: 100, respondedAt: 900, requestAt: 0 });
  assert.equal(stale.applied, false);
  assert.equal(stale.reason, 'stale-response');
  assert.equal(stale.throttleUntil, 1000);

  const stillThrottled = v.submit({ producerId: 'p1', tenant: 't1', partition: 2, bytes: 10, at: 950, requestId: 'r3' });
  assert.equal(stillThrottled.status, 'throttled');
});

test('throttleUntil 单调前进，晚到的有效响应只能延长不能缩短', () => {
  const v = new QuotaValidator({ windowMs: 1000 });

  v.applyBrokerFeedback({ tenant: 't1', partition: 0, requestId: 'r1', throttleTimeMs: 900, respondedAt: 100, requestAt: 0 });
  const shorter = v.applyBrokerFeedback({ tenant: 't1', partition: 0, requestId: 'r2', throttleTimeMs: 100, respondedAt: 200, requestAt: 50 });
  assert.equal(shorter.throttleUntil, 1000);
});

test('已被接受请求的重复重试不重复扣减配额', () => {
  const v = new QuotaValidator({ windowMs: 1000 });
  v.setQuota('t1', 1000);

  v.submit({ producerId: 'p1', tenant: 't1', partition: 0, bytes: 600, at: 0, requestId: 'r1' });
  const dup = v.submit({ producerId: 'p1', tenant: 't1', partition: 0, bytes: 600, at: 10, requestId: 'r1-retry', retryOf: 'r1' });

  assert.equal(dup.status, 'duplicate');
  assert.equal(dup.allowedBytes, 0);
  assert.equal(v.report('t1', 20).usedBytesInWindow, 600);
  assert.equal(v.report('t1', 20).erroneousRetries.length, 0);
});

test('throttle 期间绕过配额的内部重试被标记为错误重试', () => {
  const v = new QuotaValidator({ windowMs: 1000 });
  v.setQuota('t1', 1000);

  v.submit({ producerId: 'p1', tenant: 't1', partition: 0, bytes: 900, at: 0, requestId: 'r1' });
  v.applyBrokerFeedback({ tenant: 't1', partition: 0, requestId: 'r1', throttleTimeMs: 500, respondedAt: 100, requestAt: 0 });

  const rejected = v.submit({ producerId: 'p1', tenant: 't1', partition: 1, bytes: 200, at: 200, requestId: 'r2' });
  assert.equal(rejected.status, 'throttled');

  v.submit({ producerId: 'p1', tenant: 't1', partition: 1, bytes: 200, at: 300, requestId: 'r2-retry', retryOf: 'r2' });

  const report = v.report('t1', 400);
  assert.equal(report.erroneousRetries.length, 1);
  assert.equal(report.erroneousRetries[0].reason, 'retry-during-throttle');
  assert.equal(report.erroneousRetries[0].retryOf, 'r2');
});

test('超过剩余配额的内部重试被标记为错误重试并计入超限', () => {
  const v = new QuotaValidator({ windowMs: 1000 });
  v.setQuota('t1', 500);

  v.submit({ producerId: 'p1', tenant: 't1', partition: 0, bytes: 500, at: 0, requestId: 'r1' });
  v.submit({ producerId: 'p1', tenant: 't1', partition: 1, bytes: 200, at: 10, requestId: 'r2' });
  v.submit({ producerId: 'p1', tenant: 't1', partition: 1, bytes: 200, at: 20, requestId: 'r2-retry', retryOf: 'r2' });

  const report = v.report('t1', 30);
  assert.equal(report.overLimitRequests.length, 2);
  assert.equal(report.erroneousRetries.length, 1);
  assert.equal(report.erroneousRetries[0].reason, 'retry-exceeds-quota');
});
