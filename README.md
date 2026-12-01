# message-broker-producer-quota-throttle-validator
验证生产者配额、限流和背压状态

> **注意：本项目中所有 broker 状态（配额窗口、throttle time、响应到达
> 顺序、反馈延迟）均为本地模拟，不连接任何真实 broker。** 仅用于验证
> 客户端在配额触发后的行为：broker 返回 throttle time 后客户端仍发往
> 其他分区、内部重试绕过配额导致整体写入超限等问题。

## 环境

- Node.js 24.16.0（`node --test` 运行测试，无第三方依赖）

## 功能

输入 producer ID、tenant、分区、quota、throttle time、重试和 broker
反馈，计算每个请求的允许写入量和 tenant 累计速率，并输出：

- **超限请求**：超过 tenant 剩余配额的请求（`overLimitRequests`）
- **错误重试**：throttle 期间或配额耗尽时绕过配额的内部重试
  （`erroneousRetries`，原因分为 `retry-during-throttle` 与
  `retry-exceeds-quota`）
- **恢复条件**：配额窗口重置且 throttle 过期的时间点（`recovery`）

行为规则：

- 配额按 tenant 维度在该 tenant 的所有分区之间共享（跨分区共享配额）
- 已被接受请求的重复重试幂等处理，不重复扣减配额
- `throttleUntil` 单调前进：对应更旧请求的晚到响应被标记为
  `stale-response` 并忽略，throttle 状态永不回退

## 使用

```bash
node src/cli.js examples/scenario.json
```

场景文件格式见 `examples/scenario.json`：`quotas` 定义每个 tenant 的
配额（字节/窗口），`events` 为 `submit`（生产请求，可带 `retryOf`
表示重试）和 `feedback`（模拟 broker 反馈，含 `throttleTimeMs`、
`respondedAt`、`requestAt`）事件序列。

## 测试

```bash
node --test
```

覆盖多分区共享配额、tenant 间隔离、配额窗口释放、throttle 过期恢复、
旧响应晚到、幂等重试和绕过配额的错误重试。
