# cli_agents

CC 后端任务子系统：executor / backend（claude_sdk 等）/ lease / 重试 / 观测。
本 README 只记录跨模块的设计决策与已知局限；各模块细节见源码 docstring。

## 后台 SDK 停滞自愈链（auto_cancel 灰度，默认关闭）

`StallMonitor`（progress.py）两阶段 + 防抖 + 四态事件：

1. **阶段一（观测，始终开启）**：静默超 `stall_threshold_s`（默认 600s）→
   只标 `stalled_suspected` + 事件 + 告警，不杀任务。
2. **阶段二（恢复，`cc_progress.auto_cancel: true` 才生效）**：再静默
   `recovery_grace_s`（默认 300s）→ **防抖**（[ccsdk-a1fix-20260830] G3）：
   连续 2 个扫描周期、间隔 ≥ grace/2 都满足条件 → 经 `_stall_recover`
   （tools/cc_agent_tool.py）精确 interrupt 该 run 绑定的 backend。
   身份核对 owner+attempt（fence 只查不倒退），每 run 至多一次。
3. **事件四态**（G2，防假成功）：`stall_recovery_requested` → `sent`
   （cancel_fn 报告动作已发出）→ `confirmed`（后续扫描确认 run 终态）/
   `failed`（无绑定/身份不匹配/不支持 interrupt/异常/确认窗超时）。
   终态一律由 executor/lease/fencing/terminal CAS 收口，monitor 不写终态。

## 已知局限（G3 残余风险，开启灰度前必读）

SDK 只在**收到消息**时刷新 `last_event_at`（claude_sdk.py 消息循环回调）。
一个合法但连续 ~15 分钟无 SDK 消息的工具调用（大文件读、无流式输出的长
工具、长思考）仍会满足恢复条件而被 interrupt——防抖只收窄误杀窗口（防
瞬时误判），**不消除**误杀可能。

完整解（后续项，未实现）：

- **工具态豁免**：phase=tool_running 期间冻结静默计时，或对工具运行态用
  显著更高的专用阈值（如 3× threshold）；
- **心跳信号**：backend 进程内在无消息间隙发出心跳（需要 SDK/工具层
  埋点，见施工单"明确不做"——SDK 信号生产者埋点属 failoverd 侧另一仓）。

灰度开启前置条件（Codex 复审 codex-hermes-followup-20260830）：真实 SDK
卡流集成测试（不能只靠 FakeStuckBackend）、单实例 24h 观察、误杀率与
`stalled_suspected → sent → confirmed` 转化率指标达标后再放量。
