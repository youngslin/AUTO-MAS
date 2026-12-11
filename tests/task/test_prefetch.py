"""需求复查、L2 引用和只向托管节点发布成功路径。"""

import asyncio
from pathlib import Path

import pytest
from maa_adapter.config.script import MaaConfig

from app.core import Config
from app.core.background_tasks import BackgroundTaskRegistry
from app.core.downloads import DownloadManager
from app.models.schema import DownloadRequest
from app.task.prefetch import PREFETCH_PATHS_KEY, PrefetchSession
from app.utils.common.process.session import (
    DesktopProcessTarget,
    desktop_process_target,
)
from tests.config_support import activate_config
from tests.support.scheduler import create_runtime_tree


@pytest.mark.asyncio
async def test_recheck_retains_old_urls_and_updates_identity_under_lock(
    monkeypatch, tmp_path
):
    """验证配置锁内复查可增加新需求和文件身份，旧 URL 保留到统一收尾，成功路径按最新需求传递。"""
    entry = await activate_config(MaaConfig.build())
    root, script, user = await create_runtime_tree(script_id=str(entry.uid))
    monkeypatch.setattr(Config, "ScriptConfig", {entry.uid: entry})
    registry = BackgroundTaskRegistry()
    downloads = DownloadManager()
    calls = []
    writing = asyncio.Event()
    continue_download = asyncio.Event()

    async def transfer(request, path, progress):
        """记录下载请求并控制旧身份传输进度，生成带身份内容的本地测试产物。"""
        calls.append(request)
        if request.rid == "v1":
            await progress(1024**2, 2 * 1024**2, 1024**2)
            writing.set()
            await continue_download.wait()
        path.write_text(request.rid or "none")

    downloads.initialize(
        directory=tmp_path / "cache",
        max_running=3,
        attempts=1,
        retry_delay=0,
        background=registry,
        transfer=transfer,
    )
    old = DownloadRequest(url="https://example.test/old", key="update", rid="v1")
    changed = old.model_copy(
        update={"url": "https://example.test/rotated", "rid": "v2"}
    )
    added = DownloadRequest(url="https://example.test/new")
    requirements = [old]

    async def check(config):
        """确认预下载检查收到实际配置对象，并返回当前可变需求列表。"""
        assert config is entry
        return list(requirements)

    session = PrefetchSession(root, {}, downloads=downloads, check=check)
    try:
        await session.start()
        await writing.wait()

        async def progress_visible():
            """等待任务快照显示预期的下载百分比，供验证进度汇总已发布。"""
            while (
                root.current.prefetch is None
                or root.current.prefetch.progress != "50.0%"
            ):
                await asyncio.sleep(0.01)

        await asyncio.wait_for(progress_visible(), timeout=3)
        assert root.current.prefetch.status == "下载中"
        assert root.current.prefetch.package == "0/1 个文件"
        continue_download.set()
        original = await downloads.wait(old)
        requirements[:] = [old.model_copy(update={"url": "https://example.test/alias"})]
        ticket = await entry.try_lock_x()
        assert ticket is not None
        try:
            reused = await session.prepare(script, entry)
            assert reused[old.cache_key] == original.path
            requirements[:] = [changed, added]
            paths = await session.prepare(script, entry)
            assert entry.is_locked
            requirements.clear()
            assert await session.prepare(script, entry) == {}
        finally:
            await entry.unlock(ticket)
        assert Path(paths[old.cache_key]).read_text() == "v2"
        assert Path(original.path).read_text() == "v1"
        assert set(paths) == {old.cache_key, added.cache_key}
        assert script.info.params[PREFETCH_PATHS_KEY] == {}
        assert PREFETCH_PATHS_KEY not in user.info.params
        assert set(session.requests) == {old.cache_key, added.cache_key}
        await session.close()
        assert root.current.prefetch is None
        assert not downloads.list(owner=session.owner)
    finally:
        continue_download.set()
        await session.close()
        await downloads.shutdown_all()
        await registry.shutdown(timeout=2)


@pytest.mark.asyncio
async def test_failed_download_publishes_no_path(monkeypatch, tmp_path):
    """验证永久失败的预下载不会向后续专项传入文件路径。"""
    entry = await activate_config(MaaConfig.build())
    root, script, _ = await create_runtime_tree(script_id=str(entry.uid))
    monkeypatch.setattr(Config, "ScriptConfig", {entry.uid: entry})
    registry = BackgroundTaskRegistry()
    downloads = DownloadManager()

    async def transfer(*args):
        """模拟不可恢复的下载产物错误，驱动预下载失败分支。"""
        raise ValueError("invalid artifact")

    downloads.initialize(
        directory=tmp_path / "cache",
        max_running=1,
        attempts=1,
        retry_delay=0,
        background=registry,
        transfer=transfer,
    )

    async def check(_):
        """返回一个固定失败文件需求，供验证路径映射的失败隔离。"""
        return [DownloadRequest(url="https://example.test/fails")]

    session = PrefetchSession(root, {}, downloads=downloads, check=check)
    try:
        await session.start()
        assert await session.prepare(script, entry) == {}
        assert script.info.params[PREFETCH_PATHS_KEY] == {}
        await session.close()
    finally:
        await downloads.shutdown_all()
        await registry.shutdown(timeout=2)


@pytest.mark.asyncio
async def test_desktop_prefetch_keeps_admission_day_and_restores_session(
    monkeypatch, tmp_path
):
    """模拟受理后跨日，两轮预下载检查都在主桌面，取消后恢复分身上下文。"""
    entry = await activate_config(MaaConfig.build())
    root, script, _ = await create_runtime_tree(script_id=str(entry.uid))
    monkeypatch.setattr(Config, "ScriptConfig", {entry.uid: entry})
    root._schedule_day = "Tuesday" if root._schedule_day == "Monday" else "Monday"
    script._run_days = (root._schedule_day,)
    target = DesktopProcessTarget(7, tmp_path, tmp_path)
    seen = []

    async def check(config):
        seen.append(desktop_process_target.get())
        if len(seen) == 2:
            raise asyncio.CancelledError
        return []

    session = PrefetchSession(root, {}, check=check)
    token = desktop_process_target.set(target)
    try:
        await session.start()
        assert desktop_process_target.get() is target
        with pytest.raises(asyncio.CancelledError):
            await session.prepare(script, entry)
        assert seen == [None, None]
        assert desktop_process_target.get() is target
    finally:
        desktop_process_target.reset(token)
        await session.close()


@pytest.mark.asyncio
async def test_start_isolates_unconfirmed_writer_per_script(monkeypatch, tmp_path):
    """验证 PrefetchSession.start() 在检查和申请两处均按托管隔离 FluxdownCancelUnconfirmed。"""
    from app.models.task import TaskScriptItem
    from app.utils.common.fluxdown_cli import FluxdownCancelUnconfirmed

    ok_entry = await activate_config(MaaConfig.build())
    check_bad_entry = await activate_config(MaaConfig.build())
    acquire_bad_entry = await activate_config(MaaConfig.build())
    root, ok_script, _ = await create_runtime_tree(script_id=str(ok_entry.uid))
    check_bad_uid = root.scripts.add(
        TaskScriptItem,
        payload={"info": {"script_id": str(check_bad_entry.uid), "name": "check-bad"}},
    )
    acquire_bad_uid = root.scripts.add(
        TaskScriptItem,
        payload={
            "info": {"script_id": str(acquire_bad_entry.uid), "name": "acquire-bad"}
        },
    )
    await root.scripts.commit()
    check_bad_script = root.scripts[check_bad_uid]
    acquire_bad_script = root.scripts[acquire_bad_uid]
    monkeypatch.setattr(
        Config,
        "ScriptConfig",
        {
            ok_entry.uid: ok_entry,
            check_bad_entry.uid: check_bad_entry,
            acquire_bad_entry.uid: acquire_bad_entry,
        },
    )

    registry = BackgroundTaskRegistry()
    downloads = DownloadManager()
    bad_req = DownloadRequest(url="https://example.test/poison.zip", rid="v1")
    ok_req = DownloadRequest(url="https://example.test/ok.zip", rid="v1")

    async def transfer(request, path, progress):
        if request.url == bad_req.url:
            raise FluxdownCancelUnconfirmed("still writing")
        path.write_text("ok")

    downloads.initialize(
        directory=tmp_path / "cache",
        max_running=2,
        attempts=1,
        retry_delay=0,
        background=registry,
        transfer=transfer,
    )
    assert downloads.request(bad_req, owner="old")
    assert (await downloads.wait(bad_req)).writer_unconfirmed
    assert not await downloads.release(bad_req.cache_key, owner="old")

    async def check(entry):
        if entry is check_bad_entry:
            raise FluxdownCancelUnconfirmed("check unconfirmed")
        if entry is acquire_bad_entry:
            return [bad_req]
        return [ok_req]

    session = PrefetchSession(root, {}, downloads=downloads, check=check)
    try:
        await session.start()
        assert ok_req.cache_key in session.requests
        assert bad_req.cache_key not in session.requests
        assert "预下载检测到未确认停写" in check_bad_script.log
        assert "预下载检测到未确认停写" in acquire_bad_script.log
        result = await downloads.wait(ok_req)
        assert result.state == "succeeded"
        # prepare() 对受影响托管仍严格抛出 FluxdownCancelUnconfirmed，不绕过文件写入保护。
        with pytest.raises(FluxdownCancelUnconfirmed):
            await session.prepare(check_bad_script, check_bad_entry)
        with pytest.raises(FluxdownCancelUnconfirmed):
            await session.prepare(acquire_bad_script, acquire_bad_entry)
    finally:
        await session.close()
        await downloads.shutdown_all()
        await registry.shutdown(timeout=2)
