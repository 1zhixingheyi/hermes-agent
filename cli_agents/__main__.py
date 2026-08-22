"""cli_agents CLI 入口：python -m cli_agents "task"

直接调 executor.execute 跑真实 CC 任务，验证核心执行层（不接 hermes agent loop）。
第一期验证/调试用；正式入口是 hermes agent tool（Task 11）。

用法：
    python -m cli_agents "用 CC 读 cli_agents/base.py 并总结"
    python -m cli_agents "task" --timeout 300 --max-turns 10 --workdir /tmp
    python -m cli_agents "task" --allowed-tools Read,Grep,Glob
"""

from __future__ import annotations

import argparse
import sys

from cli_agents.backend_factory import create_backend
from cli_agents.config import load_cli_agents_config
from cli_agents.cost_guard import CostGuard
from cli_agents.executor import Executor
from cli_agents.repository import TaskRepository
from cli_agents.trace import TraceWriter


def _build_executor(config_path: str) -> Executor:
    cfg = load_cli_agents_config(config_path)
    repo = TaskRepository(cfg.db_path)
    trace = TraceWriter(cfg.trace_dir)
    guard = CostGuard(
        repo,
        max_calls_per_hour=cfg.max_calls_per_hour,
        max_calls_per_day=cfg.max_calls_per_day,
        max_tokens_per_task=cfg.max_tokens_per_task,
        max_tokens_per_day=cfg.max_tokens_per_day,
    )
    backend = create_backend(cfg)  # [P2-1] 工厂按 cfg.default_backend 选后端
    # [USER-PATCH: cc-reliability-a2-2-20260822] A2-2 Codex Major-5：独立 CLI 接入
    # 与 cc_agent_tool 相同的 lease/reconciler——不再无 owner/fence 保护运行
    # （此前直接 python -m cli_agents 始终未注入 LeaseManager）。reconciler 只
    # 注入对象（executor.reconcile_restart 可显式调用），不启动 daemon、不在
    # 启动时对账——共享库上其他 owner 的 running 任务不属于本进程的重启语义
    # （那是 Gateway 单实例的职责，误标会把并发任务的行翻成 interrupted）。
    import uuid as _uuid
    from cli_agents.lease import LeaseManager
    from cli_agents.reconciler import Reconciler
    lease = LeaseManager(repo)
    reconciler = Reconciler(repo, lease)
    return Executor(
        backend=backend, repo=repo, guard=guard, trace=trace,
        default_timeout=cfg.default_timeout_seconds,
        owner_instance_id=f"cli-{_uuid.uuid4().hex[:12]}",
        lease=lease,
        reconciler=reconciler,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="cli_agents",
        description="hermes CLI Agent 执行器（直接调 executor，验证/调试用）",
    )
    parser.add_argument("task", help="任务描述（传给 CC -p）")
    parser.add_argument("--workdir", default=None, help="工作目录")
    parser.add_argument("--timeout", type=int, default=None, help="超时秒（默认走 config 1200）")
    parser.add_argument("--max-turns", type=int, default=None)
    parser.add_argument("--max-budget-usd", type=float, default=None)
    parser.add_argument(
        "--allowed-tools", default=None,
        help="逗号分隔工具白名单，如 Read,Grep,Glob（默认走 config）",
    )
    parser.add_argument("--config", default="~/.hermes/config.yaml")
    args = parser.parse_args(argv)

    ex = _build_executor(args.config)

    if ex.reap_on_start() > 0:
        print("[reap] 已回收孤儿任务", file=sys.stderr)

    allowed = (
        [t.strip() for t in args.allowed_tools.split(",") if t.strip()]
        if args.allowed_tools else None
    )

    out = ex.execute(
        args.task,
        workdir=args.workdir,
        allowed_tools=allowed,
        max_turns=args.max_turns,
        max_budget_usd=args.max_budget_usd,
        timeout=args.timeout,
    )

    # 摘要
    print(f"\n=== run_id={out.run_id} exit_code={out.exit_code} ===", file=sys.stderr)
    if out.error:
        print(f"error: {out.error}", file=sys.stderr)
    cost = next(
        (a.get("total_cost_usd") for a in out.artifacts
         if isinstance(a, dict) and a.get("type") == "cost"),
        None,
    )
    tokens = next(
        (a for a in out.artifacts if isinstance(a, dict) and a.get("type") == "tokens"),
        None,
    )
    if cost is not None:
        print(f"cost_usd={cost}", file=sys.stderr)
    if tokens:
        print(
            f"tokens: input={tokens.get('input', 0)} output={tokens.get('output', 0)} "
            f"cache_read={tokens.get('cache_read', 0)}",
            file=sys.stderr,
        )
    rec = ex.status(out.run_id)
    if rec:
        print(f"db_status={rec.status} duration={rec.finished_at}", file=sys.stderr)

    # stdout 给标准输出（便于管道）
    print(out.stdout)
    return 0 if out.exit_code == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
