# SPEC-002：Codex 凭据池账号身份隔离门禁

## §0 AI 读取摘要

- **目标**：修复 `CredentialPool._sync_codex_entry_from_auth_store()` 将单例 `auth.json` 凭据错误覆盖到其他 Codex 账号池条目的问题。
- **范围**：`agent/credential_pool.py` 与对应测试；不修改 OAuth 凭据文件，不重启 Gateway。
- **根因**：当前同步只检查 `entry.source == "device_code"`，未比较 pool entry 与 auth store token 的 `account_id`。
- **验收重点**：同账号继续正常同步；不同账号绝不覆盖；缺失身份时保守不覆盖；相关回归测试通过。

## §1 背景与影响

Hermes 的 `providers.openai-codex.tokens` 只保存一个当前 Codex 登录态，而 `credential_pool.openai-codex` 可以保存多个账号。旧逻辑把这个单例登录态写进所有 `source=device_code` 的池条目，造成两个独立账号最终持有同一份 token。每日健康检查因此会误以为在检查两个账号，实际检查的是同一个账号两次。

## §2 功能要求（EARS）

### FR-1 身份匹配同步

当 provider 为 `openai-codex`、pool entry 来源为 `device_code`，且 entry token 的 `account_id` 与 auth store token 的 `account_id` 相同时，系统应保留现有同步行为：将 auth store 的最新 access/refresh/id token 写回该 entry。

### FR-2 身份不匹配隔离

当两边 `account_id` 均存在但不相同时，系统不得修改该 pool entry 的任何 OAuth 凭据字段，不得调用持久化写回。

### FR-3 身份缺失时保守处理

当任一侧无法可靠提取 `account_id` 时，系统不得把单例 auth store 凭据覆盖到 pool entry；应保持原 entry 不变。不得用 label、plan_type、email 或列表位置猜测账号身份。

### FR-4 非 Codex 行为不变

其他 provider、非 `device_code` 来源、已有刷新与轮换路径必须保持不变。

### FR-5 可观测但不泄密

如增加日志，只能记录脱敏后的 entry 标识或账号指纹，禁止打印 access token、refresh token、id token 完整值。

## §3 非目标

- 不直接修复或重写生产 `~/.hermes/auth.json` 中已经被覆盖的历史凭据。
- 不自动重新登录 Codex 账号。
- 不修改每日健康检查脚本、cron、Gateway 配置或其他 provider。
- 不重构 `CredentialPool` 类或更改凭据持久化格式。

## §4 实现约束

1. 改动必须是最小补丁，禁止整体重写 `credential_pool.py`。
2. 必须复用项目现有的 Codex token/account identity 解析逻辑；若无现成函数，可新增一个局部私有 helper，但不得引入新依赖。
3. 修改处加注释：`# [USER-PATCH: codex-pool-account-identity-20260719] ...`。
4. 禁止修改 `~/.hermes/auth.json`、创建 cron、重启 Gateway、merge、push、切分支。
5. 禁止使用 CC 的 Agent 子智能体；主会话直接完成并输出结果。

## §5 验收标准

1. 正向测试：相同 `account_id` 时，entry 被同步为 auth store 的新 token。
2. 负向测试：不同 `account_id` 时，entry 的 access/refresh/id token 逐字段保持原值，且没有持久化写回。
3. 缺失身份测试：entry 或 auth store 缺 `account_id` 时，不覆盖、不持久化。
4. 回归测试：非 `device_code` entry 不受影响。
5. 针对性测试至少连续运行两轮且全部通过。
6. 运行覆盖 `CredentialPool` 的相关测试文件，确认无回归。
7. `python -m py_compile agent/credential_pool.py` 通过。
8. `git diff --check` 通过，`git status --short` 只包含本 spec、目标源码和对应测试（允许忽略 CC debug log/`latest` 运行副产物）。

## §6 交付要求

- 不提交 commit；保留未提交改动给 Hermes 独立验收。
- 报告实际修改文件、实际测试命令及原始 pass/fail 摘要。
- 若生产源码结构与本 spec 冲突，只报告冲突，不扩大修改范围。
