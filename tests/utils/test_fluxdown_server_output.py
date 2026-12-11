"""验证 FluxDown 下载中心的产物归位和取消收尾。"""

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.utils.common import fluxdown_cli


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", ["new", "legacy", "unrelated"])
async def test_fluxdown_places_the_requested_download_in_extensionless_cache(
    monkeypatch, tmp_path, scenario
):
    url = "https://example.test/MAA-v6.23.2-win-x64.zip?ticket=1"
    destination = tmp_path / "cache" / "null-cache-identity"
    destination.parent.mkdir()
    cli = tmp_path / "fluxdown"
    task_id = "test-download"
    payload = b"completed ZIP"
    actual = destination.with_name("unrelated.zip")
    added = []

    monkeypatch.setattr(fluxdown_cli, "_server_data_dir", lambda _: tmp_path / "server")
    monkeypatch.setattr(
        fluxdown_cli,
        "fluxdown_server_ensure",
        lambda _: SimpleNamespace(gateway_port=12345, token="test"),
    )
    if scenario == "legacy":
        old_request = destination.with_name("mas-fluxdown-" + "a" * 32)
        actual = old_request.with_suffix(".zip")
        actual.write_bytes(payload)
        fluxdown_cli._map_put(
            cli,
            fluxdown_cli._map_key(url, destination),
            task_id,
            url,
            destination,
            request_path=old_request,
        )

    def run_cli(_cli, _env, args, timeout):
        nonlocal actual
        match args[0]:
            case "add":
                requested = (
                    Path(args[args.index("-d") + 1]) / args[args.index("-o") + 1]
                )
                added.append(requested)
                if scenario != "unrelated":
                    # 服务端会给无扩展名的显式文件名补上源文件的扩展名。
                    actual = (
                        requested if requested.suffix else requested.with_suffix(".zip")
                    )
                actual.write_bytes(payload)
                return 0, json.dumps([task_id])
            case "status":
                return 0, json.dumps(
                    {
                        "status": 3,
                        "saveDir": str(actual.parent),
                        "fileName": actual.name,
                    }
                )
            case "resume":
                return 0, ""
            case "pause" | "rm":
                return 0, ""
            case _:
                pytest.fail(f"Unexpected FluxDown command: {args[0]}")

    monkeypatch.setattr(fluxdown_cli, "_run_cli", run_cli)

    if scenario == "unrelated":
        with pytest.raises(RuntimeError, match="输出路径与本次请求不符"):
            await fluxdown_cli.fluxdown_server_download(url, destination, cli_exe=cli)
        assert actual.read_bytes() == payload
        assert not destination.exists()
        return

    size, _ = await fluxdown_cli.fluxdown_server_download(url, destination, cli_exe=cli)
    assert size == len(payload)
    assert destination.read_bytes() == payload
    assert not actual.exists()
    assert len(added) == (0 if scenario == "legacy" else 1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("before_pause", "version", "outcome"),
    [
        (1, "0.6.6", asyncio.CancelledError),
        (2, "0.6.6", fluxdown_cli.FluxdownCancelUnconfirmed),
        (1, "0.5.8", fluxdown_cli.FluxdownCancelUnconfirmed),
    ],
)
async def test_cancel_waits_for_fresh_fluxdown_pause(
    monkeypatch, tmp_path, before_pause, version, outcome
):
    cli = tmp_path / "fluxdown"
    destination = tmp_path / "cache"
    started = asyncio.Event()
    paused = False
    status_checks_after_pause = 0
    monkeypatch.setattr(fluxdown_cli, "_CANCEL_WRITER_GRACE_SECONDS", 0.5)

    monkeypatch.setattr(fluxdown_cli, "_server_data_dir", lambda _: tmp_path / "server")
    monkeypatch.setattr(
        fluxdown_cli,
        "fluxdown_server_ensure",
        lambda _: SimpleNamespace(gateway_port=12345, token="test"),
    )

    def run_cli(_cli, _env, args, timeout):
        nonlocal paused, status_checks_after_pause
        match args[0]:
            case "add":
                return 0, '["test-download"]'
            case "pause":
                paused = True
                return 0, ""
            case "info":
                return 0, json.dumps({"version": version})
            case "status":
                if paused:
                    status_checks_after_pause += 1
                # The supported daemon may keep publishing an active frame while flushing.
                finished = paused and (
                    status_checks_after_pause > 1 or version == "0.5.8"
                )
                status = 2 if finished else before_pause
                return 0, json.dumps(
                    {"status": status, "downloadedBytes": 10, "totalBytes": 100}
                )
            case _:
                pytest.fail(f"Unexpected FluxDown command: {args[0]}")

    async def progress(*_):
        started.set()

    monkeypatch.setattr(fluxdown_cli, "_run_cli", run_cli)
    download = asyncio.create_task(
        fluxdown_cli.fluxdown_server_download(
            "https://example.test/asset.zip",
            destination,
            cli_exe=cli,
            progress=progress,
        )
    )
    try:
        await asyncio.wait_for(started.wait(), 2)
        download.cancel()
        with pytest.raises(outcome):
            await asyncio.wait_for(download, 3)
        assert paused
        assert not destination.exists()
        assert any(
            entry["task_id"] == "test-download"
            for entry in fluxdown_cli._load_task_map(cli).values()
        )
    finally:
        if not download.done():
            download.cancel()
            await asyncio.gather(download, return_exceptions=True)


@pytest.mark.parametrize("shared", [False, True])
def test_cancel_timeout_only_discards_the_owned_transfer(monkeypatch, tmp_path, shared):
    cli = tmp_path / "fluxdown.exe"
    agent_path = tmp_path / "fluxdown-agent.exe"
    daemon_path = tmp_path / "fluxdownd.exe"
    destination = tmp_path / "package.zip"
    request = tmp_path / ("mas-fluxdown-" + "a" * 32 + ".zip")
    partial = request.with_name(request.name + ".fdownloading")
    partial.write_bytes(b"partial")
    destination.write_bytes(b"existing")
    control = tmp_path / "server"

    monkeypatch.setattr(fluxdown_cli, "_server_data_dir", lambda _: control)
    monkeypatch.setattr(
        fluxdown_cli, "_server_binaries", lambda _: (agent_path, daemon_path)
    )
    monkeypatch.setattr(fluxdown_cli, "_active_downloads", 1)
    monkeypatch.setattr(fluxdown_cli._server, "spawned_by_us", True)
    monkeypatch.setattr(
        fluxdown_cli._server, "handle", SimpleNamespace(agent_pid=100, cli_exe=cli)
    )

    killed = []
    child = SimpleNamespace(exe=lambda: str(daemon_path), is_running=lambda: False)
    agent = SimpleNamespace(
        exe=lambda: str(agent_path),
        children=lambda recursive: [child],
        is_running=lambda: False,
    )
    monkeypatch.setattr(fluxdown_cli.psutil, "Process", lambda _: agent)
    monkeypatch.setattr(fluxdown_cli, "_kill_pid", killed.append)
    url = "https://example.test/package.zip"
    key = fluxdown_cli._map_key(url, destination)
    fluxdown_cli._map_put(cli, key, "current", url, destination, request_path=request)
    if shared:
        other = tmp_path / "another.zip"
        fluxdown_cli._map_put(
            cli, fluxdown_cli._map_key(url, other), "other", url, other
        )

    assert (
        fluxdown_cli.fluxdown_server_emergency_stop_if_exclusive(cli, url, destination)
        is not shared
    )
    assert destination.read_bytes() == b"existing"
    if shared:
        assert not killed
        assert partial.is_file()
        assert key in fluxdown_cli._load_task_map(cli)
        assert fluxdown_cli._server_daemon_data_dir(cli) == control
    else:
        assert killed == [100]
        assert not partial.exists()
        assert key not in fluxdown_cli._load_task_map(cli)
        assert fluxdown_cli._server_daemon_data_dir(cli).parent == control
        assert fluxdown_cli._server.handle is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("scenario", "post_pause_status"),
    [
        ("failed", 2),
        ("failed", 4),
        ("stall", 2),
    ],
)
async def test_server_failed_and_stall_confirm_stop_and_raise_resumable(
    monkeypatch, tmp_path, scenario, post_pause_status
):
    """验证 FluxDown 0.5.9+ 断网失败与停滞超时经暂停确认后抛 FluxdownResumableError，不误升格为 writer_unconfirmed。"""
    from app.services.common.update import fluxdown as service_fluxdown

    cli = tmp_path / "fluxdown.exe"
    cli.write_bytes(b"cli")
    destination = tmp_path / "package.zip"
    paused = False
    history: list[fluxdown_cli.FluxdownDownloadRecord] = []

    monkeypatch.setattr(fluxdown_cli, "_server_data_dir", lambda _: tmp_path / "server")
    monkeypatch.setattr(fluxdown_cli, "fluxdown_find_cli", lambda *_, **__: cli)
    monkeypatch.setattr(
        fluxdown_cli, "fluxdown_server_available", lambda *_, **__: True
    )
    monkeypatch.setattr(
        fluxdown_cli,
        "fluxdown_server_ensure",
        lambda _: SimpleNamespace(gateway_port=12345, token="test"),
    )

    def run_cli(_cli, _env, args, timeout):
        nonlocal paused
        match args[0]:
            case "add":
                return 0, '["task-1"]'
            case "pause":
                paused = True
                return 0, ""
            case "info":
                return 0, json.dumps({"version": "0.6.13"})
            case "status":
                if paused:
                    return 0, json.dumps({"status": post_pause_status})
                if scenario == "failed":
                    return 0, json.dumps(
                        {"status": 4, "errorMessage": "dns error (os error 11001)"}
                    )
                return 0, json.dumps(
                    {"status": 1, "downloadedBytes": 0, "totalBytes": 100}
                )
            case _:
                pytest.fail(f"Unexpected FluxDown command: {args[0]}")

    monkeypatch.setattr(fluxdown_cli, "_run_cli", run_cli)

    async def write_history(record):
        history.append(record)

    options = service_fluxdown.FluxdownOptions(
        downloader="fluxdown",
        source="",
        cli_path=str(cli),
        segments=4,
        server_mode=True,
    )
    with pytest.raises(service_fluxdown.FluxdownResumableError):
        await service_fluxdown.download_file(
            "https://example.test/asset.zip",
            destination,
            timeout=0 if scenario == "stall" else 10,
            options=options,
            write_history=write_history,
        )
    assert paused
    assert history and history[-1].status == "interrupted"


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", ["pause_failed", "old_version", "still_active"])
async def test_server_failed_unconfirmed_stop_keeps_writer_unconfirmed(
    monkeypatch, tmp_path, reason
):
    """验证 pause 失败、旧版引擎无暂停屏障或任务仍活跃时仍严格抛 FluxdownWriterUnconfirmed。"""
    from app.services.common.update import fluxdown as service_fluxdown

    cli = tmp_path / "fluxdown.exe"
    cli.write_bytes(b"cli")
    destination = tmp_path / "package.zip"
    paused = False

    monkeypatch.setattr(fluxdown_cli, "_server_data_dir", lambda _: tmp_path / "server")
    monkeypatch.setattr(fluxdown_cli, "fluxdown_find_cli", lambda *_, **__: cli)
    monkeypatch.setattr(
        fluxdown_cli, "fluxdown_server_available", lambda *_, **__: True
    )
    monkeypatch.setattr(
        fluxdown_cli,
        "fluxdown_server_ensure",
        lambda _: SimpleNamespace(gateway_port=12345, token="test"),
    )

    def run_cli(_cli, _env, args, timeout):
        nonlocal paused
        match args[0]:
            case "add":
                return 0, '["task-1"]'
            case "pause":
                paused = True
                return (1, "err") if reason == "pause_failed" else (0, "")
            case "info":
                version = "0.5.8" if reason == "old_version" else "0.6.13"
                return 0, json.dumps({"version": version})
            case "status":
                if paused and reason == "still_active":
                    return 0, json.dumps({"status": 1})
                return 0, json.dumps({"status": 4, "errorMessage": "dns error"})
            case _:
                pytest.fail(f"Unexpected FluxDown command: {args[0]}")

    monkeypatch.setattr(fluxdown_cli, "_run_cli", run_cli)
    if reason == "still_active":
        # 仅替换 fluxdown_cli 模块引用的 time 对象，不影响 asyncio 事件循环时钟。
        from itertools import count

        ticks = count(step=5.0)
        monkeypatch.setattr(
            fluxdown_cli,
            "time",
            SimpleNamespace(
                monotonic=lambda: next(ticks),
                sleep=lambda _: None,
                time=fluxdown_cli.time.time,
                strftime=fluxdown_cli.time.strftime,
            ),
        )

    options = service_fluxdown.FluxdownOptions(
        downloader="fluxdown",
        source="",
        cli_path=str(cli),
        segments=4,
        server_mode=True,
    )
    with pytest.raises(service_fluxdown.FluxdownWriterUnconfirmed):
        await service_fluxdown.download_file(
            "https://example.test/asset.zip",
            destination,
            timeout=10,
            options=options,
        )
