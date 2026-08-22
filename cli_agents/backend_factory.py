"""cli_agents 后端工厂 + 注册表（多后端管理）。

[P2-1: multi-backend-20260704]
- create_backend(config, name): 按名字创建 backend 实例（延迟 import）。
- BackendRegistry: 多后端实例池，懒加载 + 缓存 + 统一 close。

-[T11: concurrent-backends-20260705] 原按 (backend_name, workdir) 维度池化；
[USER-PATCH: cc-sdk-conversation-isolation-20260707] 升级为
  (backend_name, workdir, conversation_scope)：
- 同 workdir + 同 conversation_scope 复用一个常驻 SDK client（stateful 续对话 + 省启动）
- 跨 workdir 不同实例（多项目并发）
- 同 workdir 不同 conversation_id 也不同实例（防 SDK client 串话）
- 每实例一把锁（同 workdir 串行，防 SDK client 串话）
- close_idle(idle_seconds) 关闭空闲超时实例释放 CC 子进程

Hermes 作为调度者管理多个领域后端（CC/codex/...），CC 是领域执行器（代码编写），
做完向 Hermes 汇报、不接管 Hermes。
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Any

from cli_agents.base import BackendBase
from cli_agents.config import CliAgentsConfig

logger = logging.getLogger(__name__)

SUPPORTED_BACKENDS = ("claude_code", "claude_sdk")


def create_backend(
    config: CliAgentsConfig,
    name: str | None = None,
    runtime_config: dict[str, str] | None = None,
) -> BackendBase:
    """按名字创建 backend 实例。name=None 用 config.default_backend。

    [USER-PATCH: cc-reliability-final-20260822] R6：runtime_config 来自 CC 运行
    路由（settings.json env 解析结果）。SDK 后端模型优先取 runtime_config 的
    model——failoverctl 切 Provider 后，新建 backend 直接走新模型/端点/凭证，
    无需重启 Gateway；runtime_config 缺 model 时回退 config.sdk_model（向后兼容）。
    """
    name = name or config.default_backend
    if name == "claude_code":
        from cli_agents.backends.claude_code import ClaudeCodeBackend
        return ClaudeCodeBackend(
            default_allowed_tools=config.claude_default_allowed_tools,
            default_max_turns=config.claude_default_max_turns,
        )
    if name == "claude_sdk":
        from cli_agents.backends.claude_sdk import ClaudeSDKBackend
        model = (runtime_config or {}).get("model") or config.sdk_model
        return ClaudeSDKBackend(
            model=model,
            default_allowed_tools=config.sdk_default_allowed_tools,
            default_max_turns=config.sdk_default_max_turns,
            default_max_budget_usd=config.sdk_default_max_budget_usd,
        )
    raise ValueError(f"未知 backend: {name!r}（支持: {', '.join(SUPPORTED_BACKENDS)}）")


class _TrackedLock:
    """[USER-PATCH: cc-reliability-a2-20260822] 带引用计数的串行锁（execution lock）。

    包一层 threading.Lock：acquire 前 +1（含等待者）、release 后 -1。registry 借此
    知道某个 key 的锁当前有没有 holder/waiter——配置变化时只关闭"没人引用"的旧
    backend，绝不替换/关闭仍有 holder/waiter 的锁（否则同 conversation 会并发）。
    锁对象 per-key 稳定（永不替换），保证同 conversation 始终串行。
    """

    __slots__ = ("_lock", "_registry", "_key")

    def __init__(self, registry: "BackendRegistry", key: tuple) -> None:
        self._lock = threading.Lock()
        self._registry = registry
        self._key = key

    def __enter__(self) -> "_TrackedLock":
        self.acquire()
        return self

    def __exit__(self, *exc) -> bool:
        self.release()
        return False

    def acquire(self, blocking: bool = True, timeout: float = -1.0) -> bool:
        self._registry._on_lock_ref(self._key, +1)
        try:
            if timeout is not None and timeout >= 0:
                ok = self._lock.acquire(blocking, timeout)
            else:
                ok = self._lock.acquire(blocking)
        except BaseException:
            self._registry._on_lock_ref(self._key, -1)
            raise
        if not ok:
            self._registry._on_lock_ref(self._key, -1)
        return ok

    def release(self) -> None:
        self._registry._on_lock_ref(self._key, -1)
        self._lock.release()

    def locked(self) -> bool:
        return self._lock.locked()


class BackendRegistry:
    """多后端实例池 + 生命周期管理（按 (name, workdir, conversation_scope) 维度池化）。

    [USER-PATCH: cc-sdk-conversation-isolation-20260707]
    常驻 SDK client 是 stateful 的；只按 workdir 池化会让同项目不同
    conversation_id 共用一个 client，出现“秒级空返回/串话”。conversation_id
    为空时使用 "__implicit__"，保持原来的“按 workdir 隐式续对话”语义。
    """

    def __init__(
        self,
        config: CliAgentsConfig,
        runtime_config_fn=None,
    ):
        """[USER-PATCH: cc-reliability-final-20260822] R6：runtime_config_fn 供每次
        get() 时解析 CC 运行路由（生产传 lambda: resolve_provider_config(...)），
        据此计算配置指纹检测 Provider/模型变化；None=不启用变化检测（单测/旧调用）。
        """
        self._config = config
        self._runtime_config_fn = runtime_config_fn
        self._backends: dict[tuple[str, str | None, str], BackendBase] = {}
        self._locks: dict[tuple[str, str | None, str], _TrackedLock] = {}
        self._last_used: dict[tuple[str, str | None, str], float] = {}
        # key -> 创建该 backend 时的运行配置指纹（None=无变化检测）
        self._fingerprints: dict[tuple[str, str | None, str], str | None] = {}
        # [USER-PATCH: cc-reliability-a2-20260822] A2-1 热重载：
        # _refs = per-key 锁引用计数（holder+waiter）；_draining = 被替换但仍被
        # 引用的旧 backend（refs 归零时才 close）。
        self._refs: dict[tuple[str, str | None, str], int] = {}
        self._draining: dict[tuple[str, str | None, str], list[BackendBase]] = {}
        self._lock = threading.Lock()

    def _resolve_runtime(self) -> tuple[str | None, dict[str, str] | None]:
        """读取当前 CC 运行配置，返回 (指纹, 配置 dict)。fn 缺失/读取失败 → (None, None)。"""
        if self._runtime_config_fn is None:
            return None, None
        try:
            cfg = self._runtime_config_fn() or {}
        except Exception as exc:  # noqa: BLE001 — 读路由失败不阻断取 backend
            logger.warning("BackendRegistry: 读 CC 运行配置失败（跳过变化检测）: %s", exc)
            return None, None
        try:
            from cli_agents.precheck import runtime_fingerprint
            return runtime_fingerprint(cfg), cfg
        except Exception as exc:  # noqa: BLE001
            logger.warning("BackendRegistry: 指纹计算失败: %s", exc)
            return None, None

    def _key(
        self,
        name: str | None,
        workdir: str | None,
        conversation_id: str | None = None,
    ) -> tuple[str, str | None, str]:
        conversation_scope = conversation_id or "__implicit__"
        return (name or self._config.default_backend, workdir, conversation_scope)

    def get(
        self,
        name: str | None = None,
        workdir: str | None = None,
        conversation_id: str | None = None,
    ) -> BackendBase:
        """取（或创建）指定 (backend, workdir, conversation_id) 的实例。

        [USER-PATCH: cc-reliability-final-20260822] R6：每次 get 先解析 CC 运行
        配置指纹，与创建该 backend 时的指纹比对——变了就关闭旧实例、以当前配置
        重建（只关本次 key 的实例，不重启 Gateway、不影响其他 workdir）。

        [USER-PATCH: cc-reliability-a2-20260822] A2-1 热重载：
        - 配置解析在 self._lock 内做（消除 TOCTOU：慢线程读旧配置不得在另一线程
          建好新 generation 后把它回滚成旧 model）。
        - 配置变化时若旧 backend 仍被引用（_refs>0，有任务在跑/在等锁）→ 标记
          draining 不关闭；refs 归零后才 close。绝不替换 execution lock。
        """
        key = self._key(name, workdir, conversation_id)
        with self._lock:
            # 配置解析 + 指纹计算在锁内（TOCTOU 修复）
            fingerprint, runtime_cfg = self._resolve_runtime()
            cached = self._backends.get(key)
            if cached is not None and fingerprint is not None \
                    and self._fingerprints.get(key) != fingerprint:
                # 受影响 backend：旧实例若无人引用则立即关闭；有人引用则 draining
                logger.info(
                    "BackendRegistry: CC 运行配置变化，重建 backend=%s workdir=%s",
                    key[0], workdir,
                )
                if self._refs.get(key, 0) > 0:
                    self._draining.setdefault(key, []).append(cached)
                else:
                    self._close_one(key, cached)
                self._backends.pop(key, None)
                cached = None
            if key not in self._backends:
                self._backends[key] = create_backend(
                    self._config, key[0], runtime_config=runtime_cfg,
                )
                # 锁 per-key 稳定：只有首次创建（或 close 清空后）才建，配置变化不替换
                if key not in self._locks:
                    self._locks[key] = _TrackedLock(self, key)
                self._fingerprints[key] = fingerprint
                logger.info(
                    "BackendRegistry: created backend=%s workdir=%s conversation_scope=%s",
                    key[0], workdir, key[2],
                )
            self._last_used[key] = time.monotonic()
        return self._backends[key]

    def _close_one(self, key, backend) -> None:
        """关闭单个 backend 实例（吞异常，不阻断重建/清理）。"""
        try:
            close = getattr(backend, "close", None)
            if callable(close):
                close()
        except Exception as exc:  # noqa: BLE001
            logger.warning("BackendRegistry close %s error: %s", key, exc)

    def get_lock(
        self,
        name: str | None = None,
        workdir: str | None = None,
        conversation_id: str | None = None,
    ) -> _TrackedLock:
        """取 (backend, workdir, conversation_id) 的串行锁（同 conversation 防串话）。

        [USER-PATCH: cc-reliability-a2-20260822] 返回 _TrackedLock（per-key 稳定、
        带引用计数），配置变化绝不替换有 holder/waiter 的锁——同 conversation 始终串行。
        """
        key = self._key(name, workdir, conversation_id)
        with self._lock:
            if key not in self._locks:
                self._locks[key] = _TrackedLock(self, key)
            return self._locks[key]

    def _on_lock_ref(self, key: tuple, delta: int) -> None:
        """锁引用计数变化（acquire +1 / release -1）；归零时关闭 draining 旧 backend。

        [USER-PATCH: cc-reliability-a2-20260822] A2-1：配置变化标记 draining 的旧
        backend，只有在最后一个 holder/waiter 释放锁后才 close——旧任务完成后才 close。
        """
        with self._lock:
            n = self._refs.get(key, 0) + delta
            if n <= 0:
                self._refs.pop(key, None)
                for old in self._draining.pop(key, []):
                    self._close_one(key, old)
            else:
                self._refs[key] = n

    def close_idle(self, idle_seconds: float = 600.0) -> int:
        """[T11] 关闭空闲超时的 backend（释放 CC 子进程）。返回关闭数。"""
        now = time.monotonic()
        closed = 0
        with self._lock:
            for key in list(self._backends.keys()):
                if now - self._last_used.get(key, now) > idle_seconds:
                    # [USER-PATCH: cc-reliability-a2-20260822] 仍被引用（任务在跑/
                    # 在等锁）→ 不关（配置变化不能关闭仍被引用的 backend）。
                    if self._refs.get(key, 0) > 0:
                        continue
                    backend = self._backends.pop(key)
                    self._locks.pop(key, None)
                    self._last_used.pop(key, None)
                    self._fingerprints.pop(key, None)
                    self._draining.pop(key, None)
                    self._refs.pop(key, None)
                    try:
                        close = getattr(backend, "close", None)
                        if callable(close):
                            close()
                        closed += 1
                    except Exception as exc:  # noqa: BLE001
                        logger.warning("BackendRegistry close_idle %s error: %s", key, exc)
        return closed

    def close(self) -> None:
        """关闭所有已创建的 backend（含 draining 中的旧 backend）。"""
        with self._lock:
            for key, backend in list(self._backends.items()):
                try:
                    close = getattr(backend, "close", None)
                    if callable(close):
                        close()
                except Exception as exc:  # noqa: BLE001
                    logger.warning("BackendRegistry: close %s error: %s", key, exc)
            # [USER-PATCH: cc-reliability-a2-20260822] 关闭 draining 中的旧 backend
            for key, old_list in self._draining.items():
                for old in old_list:
                    self._close_one(key, old)
            self._backends.clear()
            self._locks.clear()
            self._last_used.clear()
            self._fingerprints.clear()
            self._draining.clear()
            self._refs.clear()
