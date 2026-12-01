/**
 * 生产者配额 / 限流状态验证器。
 *
 * 注意：本模块不连接真实 broker，所有 broker 状态（配额窗口、
 * throttle time、响应到达顺序）均为本地模拟，仅用于验证客户端
 * 在配额触发、跨分区共享配额、旧响应晚到和内部重试场景下的行为。
 */

export class QuotaValidator {
  constructor({ windowMs = 1000 } = {}) {
    this.windowMs = windowMs;
    this.tenants = new Map();
  }

  setQuota(tenant, bytesPerSecond) {
    this._state(tenant).quotaBytesPerWindow = bytesPerSecond;
  }

  _state(tenant) {
    if (!this.tenants.has(tenant)) {
      this.tenants.set(tenant, {
        quotaBytesPerWindow: Number.POSITIVE_INFINITY,
        windowStart: null,
        usedBytes: 0,
        throttleUntil: 0,
        lastFeedbackRequestAt: Number.NEGATIVE_INFINITY,
        accepted: new Map(),
        rejected: new Set(),
        overLimitRequests: [],
        erroneousRetries: [],
        acceptedBytesTotal: 0,
        firstAcceptedAt: null,
        lastAcceptedAt: null,
      });
    }
    return this.tenants.get(tenant);
  }

  _rollWindow(state, at) {
    if (state.windowStart === null || at >= state.windowStart + this.windowMs) {
      state.windowStart = at;
      state.usedBytes = 0;
    }
  }

  /**
   * 提交一个生产请求，返回该请求的允许写入量与判定结果。
   * 配额按 tenant 维度在该 tenant 的所有分区之间共享。
   */
  submit({ producerId, tenant, partition, bytes, at, requestId, retryOf = null }) {
    const state = this._state(tenant);
    this._rollWindow(state, at);

    if (retryOf !== null && state.accepted.has(retryOf)) {
      return {
        requestId,
        producerId,
        tenant,
        partition,
        status: 'duplicate',
        allowedBytes: 0,
        reason: 'original-request-already-accepted',
      };
    }

    if (at < state.throttleUntil) {
      const retryAfterMs = state.throttleUntil - at;
      if (retryOf !== null) {
        state.erroneousRetries.push({
          requestId,
          retryOf,
          producerId,
          partition,
          at,
          reason: 'retry-during-throttle',
          retryAfterMs,
        });
      }
      state.rejected.add(requestId);
      return {
        requestId,
        producerId,
        tenant,
        partition,
        status: 'throttled',
        allowedBytes: 0,
        retryAfterMs,
      };
    }

    const remaining = state.quotaBytesPerWindow - state.usedBytes;
    const allowedBytes = Math.max(0, Math.min(bytes, remaining));
    const overLimit = bytes > allowedBytes;

    if (overLimit) {
      state.overLimitRequests.push({
        requestId,
        producerId,
        partition,
        requestedBytes: bytes,
        allowedBytes,
        at,
      });
      if (retryOf !== null) {
        state.erroneousRetries.push({
          requestId,
          retryOf,
          producerId,
          partition,
          at,
          reason: 'retry-exceeds-quota',
        });
      }
    }

    state.usedBytes += allowedBytes;
    if (allowedBytes > 0) {
      state.accepted.set(requestId, { bytes: allowedBytes, at, partition });
      state.acceptedBytesTotal += allowedBytes;
      if (state.firstAcceptedAt === null) state.firstAcceptedAt = at;
      state.lastAcceptedAt = at;
    } else {
      state.rejected.add(requestId);
    }

    return {
      requestId,
      producerId,
      tenant,
      partition,
      status: overLimit ? 'over-limit' : 'accepted',
      allowedBytes,
      remainingBytes: state.quotaBytesPerWindow - state.usedBytes,
    };
  }

  /**
   * 应用 broker 反馈（模拟）。throttle 状态只允许单调前进：
   * 对应更旧请求的晚到响应会被忽略，且 throttleUntil 永不回退。
   */
  applyBrokerFeedback({ tenant, partition, requestId, throttleTimeMs, respondedAt, requestAt }) {
    const state = this._state(tenant);

    if (requestAt < state.lastFeedbackRequestAt) {
      return {
        applied: false,
        reason: 'stale-response',
        requestId,
        partition,
        throttleUntil: state.throttleUntil,
      };
    }
    state.lastFeedbackRequestAt = requestAt;

    if (throttleTimeMs > 0) {
      state.throttleUntil = Math.max(state.throttleUntil, respondedAt + throttleTimeMs);
    }
    return {
      applied: true,
      requestId,
      partition,
      throttleUntil: state.throttleUntil,
    };
  }

  /** tenant 当前的累计接受速率（字节/秒）。 */
  cumulativeRate(tenant) {
    const state = this._state(tenant);
    if (state.firstAcceptedAt === null) return 0;
    const elapsedMs = Math.max(state.lastAcceptedAt - state.firstAcceptedAt, this.windowMs);
    return state.acceptedBytesTotal / (elapsedMs / 1000);
  }

  /** 恢复条件：配额窗口重置且 throttle 过期之后才视为恢复。 */
  recovery(tenant, at) {
    const state = this._state(tenant);
    const quotaResetAt = state.windowStart === null ? at : state.windowStart + this.windowMs;
    const recoveryAt = Math.max(quotaResetAt, state.throttleUntil);
    const conditions = [];
    if (at < quotaResetAt) conditions.push(`quota-window-resets-at-${quotaResetAt}`);
    if (at < state.throttleUntil) conditions.push(`throttle-expires-at-${state.throttleUntil}`);
    return {
      recovered: conditions.length === 0,
      recoveryAt,
      conditions,
    };
  }

  report(tenant, at) {
    const state = this._state(tenant);
    return {
      tenant,
      quotaBytesPerWindow: state.quotaBytesPerWindow,
      usedBytesInWindow: state.usedBytes,
      throttleUntil: state.throttleUntil,
      cumulativeRateBytesPerSec: this.cumulativeRate(tenant),
      overLimitRequests: [...state.overLimitRequests],
      erroneousRetries: [...state.erroneousRetries],
      recovery: this.recovery(tenant, at),
    };
  }
}
