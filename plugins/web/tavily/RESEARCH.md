# Tavily Credential Pool — 行业研究

> 研究时间：2026-06-11
> 触发：618 比价巡检 cron 任务 3 个 Tavily key 级联 exhausted

## 问题事实

| 事实 | 验证方式 |
|------|---------|
| 3 个 Tavily key 分属 3 个独立账户 | 用户确认 |
| 每个账户 1000 次/月，100 次/分钟 | 用户截图 |
| KEY_1 配额已耗尽 | curl 返回 `exceeds your plan's set usage limit` |
| KEY_2/KEY_3 配额充足 | curl 正常返回 |
| 3 个 key 在 15 秒内全部标记 exhausted（auth.json） | 时间戳 09:00:27/36/42 |
| current() 同步遍历 pool 内所有 key | 代码 L384 `for _ in range(self._pool.size)` |
| 冷却时间固定 1 小时 | 代码 `_EXHAUSTED_COOLDOWN = 3600` |
| Tavily 官方无宕机 | status.tavily.com 显示 fully operational |

## 根因链

```
KEY_1 配额耗尽 (432) 
  → search() 内同步遍历 pool
  → 15秒内连续请求 KEY_2/KEY_3（同一 IP）
  → Tavily 对该 IP 施加临时阻断 
  → KEY_2/KEY_3 也返回 432
  → 3 个 key 全标 exhausted
  → 每个都冷却 1 小时
  → 冷却过期后 pool.current() 从 index 0 开始
  → KEY_1 又 432 → 又遍历 → 恶性循环
```

## 行业参考

### AWS SDK Standard Mode
- 错误分类：transient（50ms base）× throttling（1000ms base）
- 指数退避：`random(0,1) × min(20000ms, base × 2^retry)`
- Retry quota：token bucket，耗尽后 fail fast
- **核心思想**：按错误类型分级，不统一处理

### Stripe SDK
- 429 不自动重试，交给调用方
- **核心思想**：单次调用内不循环 credential

### Hermes 官方 #15296
- 通用 credential pool 无指数退避
- 提议：连续失败计数 + `base × 2^(fails-1)` 上限 8h
- **核心思想**：自适应冷却，不做 flat TTL

### DoorDash API Best Practice
- 指数退避 + jitter + 3 次重试 + 1-5s 初始延迟
- **核心思想**：jitter 防雷暴

## 方案对比

| 维度 | 当前 | 方案 A | 方案 B（选定） |
|------|------|--------|--------------|
| 单次调用行为 | 遍历所有 key | 只试当前 key | **只试当前 key** |
| 冷却策略 | 固定 1h | 仅短冷却 5min | **按错误码分级 + 连续失败递增** |
| 429 处理 | 同 432 | 短冷却 | **5m base** |
| 432 处理 | 同 429 | 短冷却 | **5m base + 指数递增到 8h** |
| jitter | 无 | 无 | **±20% 随机抖动** |
| 成功重置 | 无 | 无 | **清除失败计数** |

## 信源

1. AWS SDK Retry Behavior: https://docs.aws.amazon.com/sdkref/latest/guide/feature-retry-behavior.html
2. Stripe SDK 429 handling: https://github.com/stripe/stripe-node/issues/1110
3. Hermes #15296: https://github.com/NousResearch/hermes-agent/issues/15296
4. DoorDash Retry Pattern: https://developer.doordash.com/en-US/docs/drive/reference/retry_pattern
5. Tavily 免费版配额（用户截图，2026-06-11）
