"""[USER-PATCH: cc-backend-followup-20260830] 需求B：run → backend 运行期绑定。

施工单 cc-backend-reliability-followup-20260830 需求 B（强制约束 5）：
现有结构（BackendRegistry 按 (backend_name, workdir, conversation_scope)
池化）无法从 run_id 精确找到 backend——run_id 是 executor 每次 execute 生成的
一次性标识，spawn 后即与 registry key 失联。后台 SDK 任务流死锁时，
StallMonitor 的恢复动作需要"精确 interrupt/invalidate 当前 run 对应的
SDK client"（不能 registry 全关、不能影响同 workdir 的其他 conversation），
故新增本最小绑定接口：

- executor 在后台任务（use_default_timeout=False → backend timeout=None）
  spawn 前 bind，spawn 结束（成功/失败/异常）finally unbind——防泄漏；
- 恢复动作经 resolve(run_id) 精确定位 backend 实例；
- 绑定记录 owner_instance_id / fencing_token / attempt_id，恢复动作执行前
  与 DB 当前值核对（owner/fence/attempt 已变化 → 不动作，施工单强制约束 2）；
- recovery_attempted 标志在锁内 CAS——每 run 恢复动作至多一次（强制约束 4）。

前台任务不 bind（有 timeout 兜底，wait_for 会超时返回）——"非后台任务豁免"
由绑定缺失天然实现（resolve 返回 None → 恢复闭包不动作）。
"""

from __future__ import annotations

import logging
import threading
from typing import Any

logger = logging.getLogger(__name__)


class RunBinding:
    """单条 run 绑定快照（resolve 返回给恢复动作的只读视图）。"""

    __slots__ = (
        "run_id", "backend", "backend_name", "workdir",
        "owner_instance_id", "fencing_token", "attempt_id",
        "_recovery_attempted",
    )

    def __init__(
        self,
        run_id: str,
        backend: Any,
        *,
        backend_name: str,
        workdir: str | None,
        owner_instance_id: str | None,
        fencing_token: int | None,
        attempt_id: str | None,
    ) -> None:
        self.run_id = run_id
        self.backend = backend
        self.backend_name = backend_name
        self.workdir = workdir
        self.owner_instance_id = owner_instance_id
        self.fencing_token = fencing_token
        self.attempt_id = attempt_id
        self._recovery_attempted = False

    @property
    def recovery_attempted(self) -> bool:
        return self._recovery_attempted


class RunBackendRegistry:
    """run_id → backend 的线程安全运行期绑定表（进程内，不落库）。

    生命周期：executor.execute() 后台路径 spawn 前 bind，spawn 的 finally
    unbind。进程崩溃后绑定随进程消失——重启后的旧 run 无绑定，恢复闭包
    resolve 不到 → 不动作（由 reconcile_restart 按租约收口，语义正确）。
    """

    def __init__(self) -> None:
        self._bindings: dict[str, RunBinding] = {}
        self._lock = threading.Lock()

    def bind(
        self,
        run_id: str,
        backend: Any,
        *,
        backend_name: str = "",
        workdir: str | None = None,
        owner_instance_id: str | None = None,
        fencing_token: int | None = None,
        attempt_id: str | None = None,
    ) -> None:
        entry = RunBinding(
            run_id, backend,
            backend_name=backend_name or getattr(backend, "backend_name", ""),
            workdir=workdir,
            owner_instance_id=owner_instance_id,
            fencing_token=fencing_token,
            attempt_id=attempt_id,
        )
        with self._lock:
            self._bindings[run_id] = entry
        logger.debug(
            "RunBackendRegistry: bind run_id=%s backend=%s owner=%s fence=%s",
            run_id, entry.backend_name, owner_instance_id, fencing_token,
        )

    def unbind(self, run_id: str) -> None:
        with self._lock:
            self._bindings.pop(run_id, None)

    def resolve(self, run_id: str) -> RunBinding | None:
        with self._lock:
            return self._bindings.get(run_id)

    def try_mark_recovery(self, run_id: str) -> RunBinding | None:
        """原子"取绑定 + 标记恢复已尝试"：已标记过 → 返回 None（每 run 至多一次）。

        恢复动作执行方（StallMonitor 的 cancel_fn 闭包）先调本方法拿到绑定
        才允许执行 interrupt——两处并发触发（daemon 扫描 + 人工）也只有一方
        拿到绑定。
        """
        with self._lock:
            entry = self._bindings.get(run_id)
            if entry is None or entry._recovery_attempted:
                return None
            entry._recovery_attempted = True
            return entry

    def bound_run_ids(self) -> list[str]:
        """当前在绑的 run_id 快照（测试/观测用）。"""
        with self._lock:
            return list(self._bindings.keys())
