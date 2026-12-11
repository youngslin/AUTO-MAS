#   Copyright © 2025-2026 AUTO-MAS Team
#   SPDX-License-Identifier: AGPL-3.0-or-later

"""L2 预下载的首任务完成与重试信号通道。

由 ScriptExpander 在执行每个托管期间绑定到 PrefetchSession，
供专项/插件通知首条任务完成或失败重登，避免下一托管预下载遮挡当前登录与更新。
"""

from collections.abc import Awaitable, Callable
from contextvars import ContextVar

script_task_completed: ContextVar[Callable[[], None] | None] = ContextVar(
    "script_task_completed", default=None
)
script_task_retrying: ContextVar[Callable[[], Awaitable[None]] | None] = ContextVar(
    "script_task_retrying", default=None
)


def report_script_task_completed() -> None:
    """通知 L2 当前托管已有首个任务节点完成，可进入下一托管预下载保护窗口。"""
    callback = script_task_completed.get()
    if callback is not None:
        callback()


async def report_script_task_retrying() -> None:
    """通知 L2 当前托管即将失败重登，撤销本次首任务完成计时并停下已开始的下一项预下载。"""
    callback = script_task_retrying.get()
    if callback is not None:
        await callback()
