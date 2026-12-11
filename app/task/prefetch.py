"""L2 的下载需求与引用；检查无锁，消费前由配置锁持有者复查。"""

from __future__ import annotations

import asyncio
import time
from contextlib import asynccontextmanager, suppress
from typing import TYPE_CHECKING
from uuid import UUID

from app.core import BackgroundTaskManager, Config, Downloads, Plugin
from app.core.background_tasks import BackgroundTaskGroup
from app.models.schema import DownloadRequest
from app.models.task import TaskMode, WSTaskPrefetchData
from app.utils.common.fluxdown_cli import FluxdownCancelUnconfirmed
from app.utils.common.process.session import desktop_process_target

if TYPE_CHECKING:
    from app.models.task import TaskScriptItem

PREFETCH_PATHS_KEY = "prefetch_paths"
PREFETCH_GRACE_SECONDS = 60.0
PREFETCH_POLL_SECONDS = 0.5
_ACTIVE_STATES = {"pending", "running", "retrying", "cancelling"}


@asynccontextmanager
async def _main_desktop():
    """下载由主后端共享，检查、申请和释放都不能继承分身的进程范围。"""
    token = desktop_process_target.set(None)
    try:
        yield
    finally:
        desktop_process_target.reset(token)


class PrefetchSession:
    def __init__(self, task, factories, *, downloads=None, check=None):
        """绑定本次 L2 及新旧检查入口，建立下载使用者身份和待释放资源键记录。"""
        self.task = task
        self.factories = factories
        self.downloads = downloads or Downloads
        self.owner = f"task:{task.uid}"
        self.requests: dict[str, DownloadRequest] = {}
        self._targets: dict[str, dict[str, None]] = {}
        self.check = check or self._check
        self._progress_group: BackgroundTaskGroup | None = None
        self._watch_task: asyncio.Task[None] | None = None
        self._watch_acquire_task: asyncio.Task[set[str]] | None = None
        self._watch_script: TaskScriptItem | None = None
        self._watch_next_script: TaskScriptItem | None = None
        self._watch_keys: set[str] = set()
        self._first_completed_at: float | None = None
        self._watch_epoch = 0
        self._watch_signal = asyncio.Event()

    async def _set_progress(self, value: WSTaskPrefetchData | None) -> None:
        """仅在预下载汇总发生变化时更新并提交任务进度，避免重复推送相同状态。"""
        if self.task.current.prefetch != value:
            self.task.current.prefetch = value
            await self.task.commit()

    async def _report_progress(self) -> None:
        """只在所属协程提交展示字段，不让下载任务写任务树或创建文件运行节点。"""
        while True:
            transfers = [
                (request, self.downloads.query(request))
                for request in tuple(self.requests.values())
            ]
            if transfers:
                snapshots = [snapshot for _, snapshot in transfers]
                active = [
                    request
                    for request, snapshot in transfers
                    if snapshot.state in _ACTIVE_STATES
                ]
                displayed = active or [request for request, _ in transfers]
                targets = dict.fromkeys(
                    name
                    for request in displayed
                    for name in self._targets[request.cache_key]
                )
                methods = dict.fromkeys(
                    filter(None, map(self.downloads.transfer_method, displayed))
                )
                failed = any(
                    item.state in {"failed", "cancelled", "not_found"}
                    for item in snapshots
                )
                done = sum(item.state == "succeeded" for item in snapshots)
                downloaded = sum(item.downloaded for item in snapshots)
                total = sum(item.total for item in snapshots)
                speed = sum(item.speed for item in snapshots if item.state == "running")
                await self._set_progress(
                    WSTaskPrefetchData(
                        target="、".join(targets),
                        method=" / ".join(methods),
                        status="下载中"
                        if active
                        else "预下载失败，运行时重新准备"
                        if failed
                        else "检查／准备完成",
                        package=f"{done}/{len(snapshots)} 个文件",
                        progress=f"{min(downloaded / total, 1):.1%}"
                        if total > 0
                        else "",
                        size=f"{downloaded / 1024**2:.1f}/{total / 1024**2:.1f} MiB"
                        if total > 0
                        else f"{downloaded / 1024**2:.1f} MiB",
                        rate=f"{speed / 1024**2:.1f} MiB/s" if active else "",
                    )
                )
            await asyncio.sleep(1)

    async def _check(self, entry) -> list[DownloadRequest]:
        """按配置类型选择插件声明或旧专项固定方法检查预下载需求，无声明时返回空列表。"""
        from app.models.config import ScriptEntry

        if isinstance(entry, ScriptEntry):
            return await Plugin.check_prefetch(entry)
        factory = self.factories.get(type(entry))
        if factory is None:
            return []
        # 旧登记提供的是构造函数；用真实任务节点构造兼容运行器，再读取固定检查入口。
        script = next(
            item for item in self.task.script_list if item.script_id == str(entry.uid)
        )
        callback = getattr(factory(script), "check_prefetch", None)
        return await callback(entry) if callback is not None else []

    async def _requirements(self, script, entry) -> list[DownloadRequest] | None:
        """仅为自动代理任务检查预下载需求，普通检查失败时记录原因并允许后续运行自行准备。"""
        if self.task.info.mode != TaskMode.AUTO_PROXY:
            return []
        try:
            return await self.check(entry)
        except FluxdownCancelUnconfirmed:
            raise
        except Exception as error:
            await script.set_log(f"预下载检查失败，运行时将重新准备：{error}")
            return None

    async def _acquire(
        self,
        target: str,
        requests: list[DownloadRequest],
        *,
        added: set[str] | None = None,
    ) -> set[str]:
        """逐项申请下载，忙时等待重试直到受理；登记待释放引用，并为本 L2 启动进度汇总任务。"""
        newly_added = added if added is not None else set()
        for request in requests:
            while True:
                try:
                    if self.downloads.request(request, owner=self.owner):
                        break
                except FluxdownCancelUnconfirmed:
                    if not await self.downloads.recheck_unconfirmed(request.cache_key):
                        raise
                    if self.downloads.request(request, owner=self.owner):
                        break
                await asyncio.sleep(1)
            # 被拒绝的申请不计入；同一资源复查改变地址或身份仍只保留一份引用。
            key = request.cache_key
            previous = self.requests.get(key)
            if previous is None:
                newly_added.add(key)
            if previous is None or previous.identity != request.identity:
                self._targets[key] = {}
            self.requests[key] = request
            self._targets[key][target] = None
            if self._progress_group is None:
                self._progress_group = BackgroundTaskManager.register_group(
                    f"prefetch-progress:{self.task.uid}", max_running=1, max_retained=1
                )
                self._progress_group.spawn(self._report_progress, retain_result=False)
        return newly_added

    @_main_desktop()
    async def start_script(
        self, script: TaskScriptItem, *, added: set[str] | None = None
    ) -> set[str]:
        """为单个待执行托管检查并提交预下载，未确认停写按托管隔离记录，不阻断其他托管。"""
        if not self.task.scheduled_this_run(script):
            return set()
        entry = Config.ScriptConfig.get(UUID(script.script_id))
        if entry is None or (
            script._config_ref is not None and script._config_ref() is not entry
        ):
            return set()
        try:
            requirements = await self._requirements(script, entry)
        except FluxdownCancelUnconfirmed as error:
            await script.set_log(
                f"预下载检测到未确认停写，已跳过该托管预下载，将在执行时复查：{error}"
            )
            return set()
        if not requirements:
            return set()
        try:
            return await self._acquire(script.info.name, requirements, added=added)
        except FluxdownCancelUnconfirmed as error:
            await script.set_log(
                f"预下载检测到未确认停写，已跳过该托管预下载，将在执行时复查：{error}"
            )
            return set()

    @_main_desktop()
    async def start(self) -> None:
        """在获取专项配置锁前检查本次可执行脚本的预下载需求，收集完成后按脚本隔离提交下载申请。"""
        collected: list[tuple[TaskScriptItem, list[DownloadRequest]]] = []
        for script in self.task.script_list:
            if not self.task.scheduled_this_run(script):
                continue
            entry = Config.ScriptConfig.get(UUID(script.script_id))
            if entry is not None and (
                script._config_ref is None or script._config_ref() is entry
            ):
                try:
                    requirements = await self._requirements(script, entry)
                except FluxdownCancelUnconfirmed as error:
                    await script.set_log(
                        f"预下载检测到未确认停写，已跳过该托管预下载，将在执行时复查：{error}"
                    )
                    continue
                if requirements is not None:
                    collected.append((script, requirements))
        for script, requests in collected:
            try:
                await self._acquire(script.info.name, requests)
            except FluxdownCancelUnconfirmed as error:
                await script.set_log(
                    f"预下载检测到未确认停写，已跳过该托管预下载，将在执行时复查：{error}"
                )

    @staticmethod
    def _has_tree_completion(script: TaskScriptItem) -> bool:
        """统一检测运行树中的首任务完成：LogFlow 首个成功节点或首个账号完成。"""
        for user in script.users.values():
            if user.status == "完成":
                return True
            if any(node.status == "success" for node in user.log_analysis.nodes):
                return True
        return False

    def mark_task_completed(self) -> None:
        """由当前托管的成功回调登记首个任务完成时刻，唤醒预下载观察协程。"""
        if self._watch_script is None:
            return
        if self._watch_script.status not in ("等待", "运行"):
            return
        if self._first_completed_at is None:
            self._first_completed_at = time.monotonic()
            self._watch_signal.set()

    def watch(
        self, current_script: TaskScriptItem, next_script: TaskScriptItem
    ) -> None:
        """在当前托管首任务完成并通过保护窗口后，再启动下一个待执行托管的预下载。"""
        if self.task.info.mode != TaskMode.AUTO_PROXY:
            return
        if self._watch_task is not None and not self._watch_task.done():
            raise RuntimeError("上一次预下载观察尚未结束，禁止重复启动观察")
        self._watch_script = current_script
        self._watch_next_script = next_script
        self._watch_keys = set()
        self._first_completed_at = None
        self._watch_epoch += 1
        self._watch_signal = asyncio.Event()
        self._watch_task = asyncio.create_task(
            self._watch(current_script, next_script, self._watch_epoch)
        )

    async def _watch(
        self,
        current_script: TaskScriptItem,
        next_script: TaskScriptItem,
        start_epoch: int,
    ) -> None:
        """等待当前托管首任务完成并稳定度过保护窗口，再为下一托管提交预下载。"""
        epoch = start_epoch
        while True:
            if self._watch_epoch != epoch:
                epoch = self._watch_epoch
            status = current_script.status
            if status == "等待":
                self._watch_signal.clear()
                with suppress(TimeoutError):
                    await asyncio.wait_for(
                        self._watch_signal.wait(), timeout=PREFETCH_POLL_SECONDS
                    )
                continue
            if status != "运行":
                return
            if self._first_completed_at is None and self._has_tree_completion(
                current_script
            ):
                self._first_completed_at = time.monotonic()
            completed_at = self._first_completed_at
            if completed_at is not None:
                remaining = PREFETCH_GRACE_SECONDS - (time.monotonic() - completed_at)
                if remaining <= 0:
                    acquire_task = asyncio.create_task(
                        self.start_script(next_script, added=self._watch_keys)
                    )
                    self._watch_acquire_task = acquire_task
                    try:
                        await acquire_task
                    except asyncio.CancelledError:
                        current = asyncio.current_task()
                        if self._watch_epoch != epoch and (
                            current is None or current.cancelling() == 0
                        ):
                            # 失败重登撤销了本轮计时：回到等待重登后的首任务完成。
                            continue
                        raise
                    finally:
                        if self._watch_acquire_task is acquire_task:
                            self._watch_acquire_task = None
                    return
                wait_seconds = min(remaining, PREFETCH_POLL_SECONDS)
            else:
                wait_seconds = PREFETCH_POLL_SECONDS
            self._watch_signal.clear()
            with suppress(TimeoutError):
                await asyncio.wait_for(self._watch_signal.wait(), timeout=wait_seconds)

    @_main_desktop()
    async def on_script_retrying(self) -> None:
        """当前托管真实失败重登前，撤销首任务完成计时并停下已开始的下一项预下载。"""
        if self._watch_script is None:
            return
        self._watch_epoch += 1
        self._first_completed_at = None
        self._watch_signal.set()
        acquire_task = self._watch_acquire_task
        if acquire_task is not None and not acquire_task.done():
            acquire_task.cancel()
            with suppress(asyncio.CancelledError):
                await acquire_task
        next_script = self._watch_next_script
        for url in tuple(self._watch_keys):
            if await self.downloads.release(url, owner=self.owner):
                self._watch_keys.discard(url)
                self.requests.pop(url, None)
                self._targets.pop(url, None)
            elif next_script is not None:
                await next_script.set_log(
                    "预下载暂停未确认停写，已保留状态并在执行该托管时复查"
                )
        if not self.requests and self._progress_group is not None:
            await BackgroundTaskManager.unregister_group(self._progress_group)
            self._progress_group = None
            await self._set_progress(None)
        if (
            (self._watch_task is None or self._watch_task.done())
            and self._watch_script is not None
            and self._watch_next_script is not None
            and self._watch_script.status in ("等待", "运行")
        ):
            self._watch_task = asyncio.create_task(
                self._watch(
                    self._watch_script, self._watch_next_script, self._watch_epoch
                )
            )

    async def finish_watch(self, *, cancelled: bool = False) -> None:
        """结束当前托管对应的预下载观察；正常收尾时等待已发出的预下载登记收敛。"""
        watcher = self._watch_task
        acquire_task = self._watch_acquire_task
        try:
            if watcher is not None and not watcher.done():
                if cancelled or acquire_task is None:
                    watcher.cancel()
                    with suppress(asyncio.CancelledError):
                        await watcher
                else:
                    try:
                        await asyncio.shield(watcher)
                    except asyncio.CancelledError:
                        watcher.cancel()
                        with suppress(asyncio.CancelledError):
                            await watcher
                        raise
            elif watcher is not None:
                with suppress(asyncio.CancelledError):
                    watcher.result()
        finally:
            self._watch_task = None
            self._watch_acquire_task = None
            self._watch_script = None
            self._watch_next_script = None
            self._watch_keys.clear()
            self._first_completed_at = None

    @_main_desktop()
    async def prepare(self, script, entry) -> dict[str, str]:
        """在调用者已取得 X 锁后复查并等待需求；不再需要的资源引用留到 L2 final 释放。"""
        requirements = await self._requirements(script, entry)
        if requirements is not None:
            await self._acquire(script.info.name, requirements)
        paths: dict[str, str] = {}
        for request in requirements or ():
            result = await self.downloads.wait(request)
            if result.writer_unconfirmed:
                raise FluxdownCancelUnconfirmed("预下载未确认停写，不能继续准备托管")
            if result.state == "succeeded" and result.path:
                paths[request.cache_key] = result.path
            else:
                await script.set_log(
                    f"预下载未完成（{result.state}），运行时将重新准备"
                )
        if (
            paths
            or requirements is None
            or requirements
            or PREFETCH_PATHS_KEY in script.info.params
        ):
            script.info.params = {**script.info.params, PREFETCH_PATHS_KEY: paths}
            await script.commit()
        return paths

    @_main_desktop()
    async def close(self) -> None:
        """停止观察与进度汇总并清空显示，按资源键释放本 L2 的全部引用，停写未确认时保留错误。"""
        await self.finish_watch(cancelled=True)
        if self._progress_group is not None:
            await BackgroundTaskManager.unregister_group(self._progress_group)
            self._progress_group = None
        await self._set_progress(None)
        unsafe = False
        for url in tuple(self.requests):
            if await self.downloads.release(url, owner=self.owner):
                del self.requests[url]
                del self._targets[url]
            else:
                unsafe = True
        if unsafe:
            raise FluxdownCancelUnconfirmed("预下载清理未确认停写")
