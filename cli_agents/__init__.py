"""hermes CLI Agent 执行器 — 可靠调用外部 CLI agent（Claude Code / codex）。

仅管 subprocess CLI 形态；API 直连形态走 hermes model provider，不在此模块。

设计目标（spec: docs/cli-agents-cc-backend-design.md）：
- 可靠 spawn（修复 interop 断点）
- 进程生命周期管理（超时/进程组 kill/孤儿回收）
- 全链路可观测（trace + 状态 + 通知）
- 配额防护（频率护栏 + 用量记录）
- 重启安全（持久化 + 不续跑）
- 可扩展（backend 抽象，第二期加 codex）
"""
