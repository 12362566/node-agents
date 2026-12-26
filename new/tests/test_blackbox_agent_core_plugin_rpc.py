"""0.2.9 按调用插件通道：Plugin/Mount/TaskServer/ClientProxy/get_client 非 root bwrap 隔离与可恢复收据。"""
from __future__ import annotations

import ast
import asyncio
import json
import os
import socket
import stat
import tempfile
import threading
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from agent_core import (
    Decision, EventDraft, InMemoryTaskStoreBackend, Mount, Plugin, PluginRegistry, PolicyResult,
    ScopeCallerCheck, TaskServer, TransactionalTaskStore, WriteFence,
    build_default_event_registry, content_ref_to_dict, current_call_scope,
    current_claim_generation, current_task_store, current_write_fence,
    recover_plugin_calls,
)
from agent_core.container import (
    CallScope, DirectoryWorkspaceHandle, NetworkPolicy, ResourceLimits, RuntimePolicy,
    TaskContainer, ToolboxRef,
)
from agent_core.plugin import Plugin as PluginFromPluginPackage, Mount as MountFromPluginPackage
from agent_core.plugin.scope import (
    current_call_scope as scope_call, current_task_store as scope_store,
    current_write_fence as scope_fence,
)

ROOTFS = Path(__file__).resolve().parents[1] / "toolbox" / "agent-rootfs.tar.gz"


class probe(Plugin):
    prompt = "使用 probe 插件执行回显。"
    docs = "调用 get_client().plugin('probe').ping(value) 回显数据。"

    def __init__(self) -> None:
        self.calls: list[str] = []

    def ping(self, value: str = "ok") -> dict[str, Any]:
        self.calls.append(value)
        scope = current_call_scope()
        return {
            "pong": value,
            "task_id": scope.task_id if scope else None,
            "node_id": scope.node_id if scope else None,
            "branch_id": scope.branch_id if scope else None,
            "visit": scope.visit if scope else None,
            "call_id": scope.call_id if scope else None,
            "store": current_task_store() is not None,
            "fence": current_write_fence() is not None,
            "generation": current_claim_generation(),
        }

    def echo(self, method: Any = None, plugin: Any = None, timeout: Any = None) -> dict[str, Any]:
        return {"method": method, "plugin": plugin, "timeout": timeout}

    def echo_timeout(self, timeout: int = 0) -> dict[str, int]:
        return {"timeout": timeout}

    def fail(self, message: str) -> None:
        raise ValueError(message)

    async def slow(self) -> str:
        await asyncio.sleep(0.01)
        scope = current_call_scope()
        return scope.node_id if scope else ""

    async def inspect(self) -> dict[str, Any]:
        scope = current_call_scope()
        store = current_task_store()
        fence = current_write_fence()
        view = await store.load(scope.task_id)
        return {"task_id": scope.task_id, "events": len(view.history),
                "fence_task": fence.task_id, "fence_kind": fence.kind}


class notes(Plugin):
    prompt = "记录提示"
    docs = "调用 notes.submit"


class judge(Plugin):
    prompt = "判定提示"


class marker_a(Plugin):
    docs = "A 任务插件"

    def probe(self) -> str:
        return "A"


class marker_b(Plugin):
    docs = "B 任务插件"

    def probe(self) -> str:
        return "B"


class allow_policy:
    async def plugin_call(self, req: Any) -> PolicyResult:
        return PolicyResult(Decision.ALLOW, reason_code="ok")


class deny_policy:
    async def plugin_call(self, req: Any) -> PolicyResult:
        return PolicyResult(Decision.DENY, reason_code="plugin_denied", message="denied by test policy")


async def _task(task_id: str) -> tuple[TransactionalTaskStore, Any, Any, WriteFence]:
    store = TransactionalTaskStore(InMemoryTaskStoreBackend(), registry=build_default_event_registry())
    input_ref = await store.put_content(b"input", encoding="utf-8", media_type="text/plain")
    await store.create_task(task_id, input_ref=input_ref, events=[EventDraft(
        event_id=f"ev:{task_id}:created", type="task.created",
        payload={
            "task_id": task_id, "input_ref": content_ref_to_dict(input_ref),
            "input_digest": input_ref.digest, "initial_stage": "recon",
            "target_urls": ["https://example.test/app"], "contract_manifest": {},
            "plugin_refs": [], "host_plugin_version": "0.2.9",
        },
        actor={"kind": "operator", "id": "test"},
    )])
    lease = await store.acquire_claim(task_id, "runner", ttl_seconds=60)
    fence = WriteFence(kind="claim", task_id=task_id, generation=lease.generation, claim_token=lease.token)
    return store, lease, input_ref, fence


def _scope(task_id: str, call_id: str, node_id: str, *, visit: int = 1, workspace: Any) -> CallScope:
    return CallScope(
        task_id=task_id, call_id=call_id, node_id=node_id, branch_id="branch-1", visit=visit,
        workspace=workspace, readonly_layers=(), network=NetworkPolicy.NONE,
        limits=ResourceLimits(max_processes=64, memory_limit=256 * 1024 * 1024, core_limit=0,
                              timeout=20.0, output_limit=200_000),
        env_allowlist=("PATH", "HOME", "USER", "LANG", "PWD", "PLAYWRIGHT_BROWSERS_PATH", "TERM"),
    )


async def test_plugin_exports_and_mount_scoped_context_consistency() -> None:
    assert PluginFromPluginPackage is Plugin and MountFromPluginPackage is Mount
    assert scope_call is current_call_scope and scope_store is current_task_store
    assert scope_fence is current_write_fence
    assert current_call_scope() is None
    assert current_task_store() is None
    assert current_write_fence() is None
    assert current_claim_generation() is None


async def test_plugin_registry_mount_prompt_docs_and_mount_events() -> None:
    store, _lease, _input, fence = await _task("task-mount")
    registry = PluginRegistry()
    for plugin_cls in (notes, judge):
        registry.register(plugin_cls)
    server = TaskServer("task-mount", store=store)
    mount = Mount(server, registry, task_id="task-mount", store=store)
    node = type("Node", (), {"plugins": (notes,), "prompt": "节点提示"})()
    role = type("Role", (), {"plugins": (judge,), "prompt": "角色提示"})()
    assert mount.apply(node, role) == [notes, judge]
    assert server.registered() == ["judge", "notes"]
    assert mount.plugin_prompt() == "记录提示\n\n判定提示"
    assert mount.plugin_docs() == "[notes]\n调用 notes.submit"
    await mount.record_mounted_events(fence)
    view = await store.load("task-mount")
    mounted = sorted(event.payload["plugin"] for event in view.history if event.type == "plugin.mounted")
    assert mounted == ["judge", "notes"]
    await mount.unmount_all_async(fence)
    assert server.registered() == []
    view = await store.load("task-mount")
    assert sorted(event.payload["plugin"] for event in view.history if event.type == "plugin.unmounted") == [
        "judge", "notes"]
    server.close()


async def test_scoped_capability_policy_receipts_deny_stale_terminal_and_recovery() -> None:
    store, lease, _input, fence = await _task("task-rpc")
    base = Path(tempfile.mkdtemp(prefix="t51-unit-"))
    (base / "ws").mkdir(mode=0o700)
    handle = DirectoryWorkspaceHandle(base, "ws", handle_id="ws-1")
    scope = _scope("task-rpc", "call-1", "node-1", workspace=handle)
    plugin = probe()
    server = TaskServer("task-rpc", store=store, policy=deny_policy())
    server.start()
    server.register(plugin, "probe")
    denied = ScopeCallerCheck(scope, claim_generation=fence.generation, fence=fence)
    with pytest.raises(PermissionError, match="denied by test policy"):
        await server.invoke("probe", "ping", ("denied",), {}, checker=denied)
    assert plugin.calls == []
    view = await store.load("task-rpc")
    denied_events = [event for event in view.history if event.type == "plugin.call.result"]
    assert denied_events and denied_events[-1].payload["state"] == "denied"
    assert any(event.type == "policy.decision" and event.payload["hook"] == "plugin_call"
               and event.payload["decision"] == "deny" for event in view.history)

    server.policy = allow_policy()
    allowed = ScopeCallerCheck(scope, claim_generation=fence.generation, fence=fence)
    result = await server.invoke("probe", "ping", ("ok",), {}, checker=allowed)
    assert result["pong"] == "ok" and result["task_id"] == "task-rpc"
    assert result["node_id"] == "node-1" and result["visit"] == 1 and result["call_id"] == "call-1"
    assert result["store"] is True and result["fence"] is True and result["generation"] == fence.generation
    # 方法返回后三个调用上下文必须清除，不能泄漏到下一次调用。
    assert current_call_scope() is None
    assert current_task_store() is None
    assert current_write_fence() is None
    assert current_claim_generation() is None
    # 方法内 TaskStore/fence 与 CallScope 一致：重新进入一次验证。
    store_probe = await server.invoke("probe", "ping", ("ctx",), {}, checker=allowed)
    assert store_probe["task_id"] == fence.task_id and store_probe["store"] is True
    assert store_probe["fence"] is True and store_probe["generation"] == fence.generation
    assert current_task_store() is None and current_write_fence() is None
    assert await server.invoke("probe", "slow", (), {}, checker=allowed) == "node-1"
    assert (await server.invoke("probe", "ping", (), {}, checker=allowed))["pong"] == "ok"
    assert plugin.calls == ["ok", "ctx", "ok"]
    store_check = await server.invoke("probe", "inspect", (), {}, checker=allowed)
    assert store_check["task_id"] == "task-rpc" and store_check["events"] > 0
    assert store_check["fence_task"] == store_check["task_id"]
    assert store_check["fence_kind"] == "claim"
    assert current_task_store() is None and current_write_fence() is None and current_call_scope() is None
    view = await store.load("task-rpc")
    admitted = [e for e in view.history if e.type == "plugin.call.admitted"]
    completed = [e for e in view.history if e.type == "plugin.call.result" and e.payload["state"] == "completed"]
    assert len(admitted) == len(completed) >= 3
    assert any(event.type == "policy.decision" and event.payload["decision"] == "allow"
               and event.payload["hook"] == "plugin_call" for event in view.history)
    result_ref = completed[-1].payload["result_ref"]
    assert isinstance(result_ref, dict) and result_ref.get("digest", "").startswith("sha256:")
    with pytest.raises(ValueError, match="bad value"):
        await server.invoke("probe", "fail", ("bad value",), {}, checker=allowed)
    assert plugin.calls == ["ok", "ctx", "ok"]
    view = await store.load("task-rpc")
    failed = [e for e in view.history if e.type == "plugin.call.result" and e.payload["state"] == "failed"]
    assert failed and failed[-1].payload["error_code"] == "ValueError"

    peer_checker = ScopeCallerCheck(scope, claim_generation=fence.generation, fence=fence)
    with pytest.raises(PermissionError):
        peer_checker.check_peer((os.getpid(), os.geteuid() + 1, os.getegid()))
    assert not peer_checker.active
    token_checker = ScopeCallerCheck(scope, claim_generation=fence.generation, fence=fence)
    with pytest.raises(PermissionError):
        token_checker.verify("wrong-token", (os.getpid(), os.geteuid(), os.getegid()))
    assert not token_checker.active

    await store.release_claim(lease)
    lease2 = await store.acquire_claim("task-rpc", "runner-2", ttl_seconds=60)
    fence2 = WriteFence(kind="claim", task_id="task-rpc", generation=lease2.generation, claim_token=lease2.token)
    stale = ScopeCallerCheck(scope, claim_generation=fence.generation, fence=fence)
    with pytest.raises(PermissionError, match="领取代次"):
        await server.invoke("probe", "ping", ("stale",), {}, checker=stale)
    assert plugin.calls == ["ok", "ctx", "ok"]

    tx = await store.begin("task-rpc", fence2)
    await tx.append([EventDraft(
        event_id="ev:plugin.call.admitted:stale-call", type="plugin.call.admitted",
        payload={
            "call_id": "stale-call", "task_id": "task-rpc", "node_id": "node-1",
            "branch_id": "branch-1", "visit": 1, "claim_generation": fence2.generation,
            "plugin": "probe", "plugin_version": "1", "method": "ping",
            "arguments_digest": "sha256:" + "0" * 64, "policy_decision_id": "dec:x",
            "admission_id": "padm:x", "capability_id": "cap:x", "outer_call_id": "call-1",
        }, actor={"kind": "runtime", "id": "test"},
    )])
    await tx.commit()
    assert await recover_plugin_calls(store, "task-rpc", fence2) == 1
    view = await store.load("task-rpc")
    unknown = [e for e in view.history if e.type == "plugin.call.result"
               and e.payload.get("call_id") == "stale-call"]
    assert len(unknown) == 1 and unknown[0].payload["error_code"] == "plugin_call_outcome_unknown"
    assert plugin.calls == ["ok", "ctx", "ok"]

    tx_done = await store.begin("task-rpc", fence2)
    await tx_done.append([EventDraft(
        event_id="ev:task.finished:task-rpc", type="task.finished",
        payload={"status": "completed", "reasons": [], "decision_id": "dec:done",
                 "horizon_ref": "horizon:test", "deliveries": [], "terminal": True},
        actor={"kind": "runtime", "id": "test"},
    )])
    await tx_done.commit()
    terminal_checker = ScopeCallerCheck(scope, claim_generation=fence2.generation, fence=fence2)
    with pytest.raises(PermissionError, match="终态"):
        await server.invoke("probe", "ping", ("terminal",), {}, checker=terminal_checker)
    assert plugin.calls == ["ok", "ctx", "ok"]
    assert current_call_scope() is None
    server.close()


def _raw_call(socket_path: Path, payload: dict[str, Any]) -> dict[str, Any]:
    connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    connection.settimeout(10.0)
    try:
        connection.connect(str(socket_path))
        connection.sendall((json.dumps(payload) + "\n").encode("utf-8"))
        chunks: list[bytes] = []
        while True:
            chunk = connection.recv(65536)
            if not chunk:
                break
            chunks.append(chunk)
            if b"\n" in chunk:
                break
        return json.loads(b"".join(chunks).decode("utf-8"))
    finally:
        connection.close()


@pytest.mark.skipif(os.geteuid() == 0, reason="需要真实非 root 用户命名空间")
@pytest.mark.skipif(not ROOTFS.is_file(), reason="缺少 agent-core toolbox rootfs")
async def test_real_non_root_bwrap_percall_plugin_channel_isolation_and_cleanup() -> None:
    base = Path(tempfile.mkdtemp(prefix="t51-bwrap-"))
    (base / "containers").mkdir(mode=0o700)
    (base / "ws-a").mkdir(mode=0o700)
    (base / "ws-b").mkdir(mode=0o700)
    (base / "ws-a2").mkdir(mode=0o700)
    policy = RuntimePolicy(base_dir=str(base / "containers"))
    server_a = TaskServer("task-A")
    server_a.start()
    plugin_a = probe()
    server_a.register(plugin_a, "probe")
    server_a.register(marker_a(), "marker_a")
    server_b = TaskServer("task-B")
    server_b.start()
    plugin_b = probe()
    server_b.register(plugin_b, "probe")
    server_b.register(marker_b(), "marker_b")
    container_a = TaskContainer("task-A", runtime_policy=policy)
    container_b = TaskContainer("task-B", runtime_policy=policy)
    await container_a.start(rootfs_ref=ToolboxRef(archive=ROOTFS))
    await container_b.start(rootfs_ref=ToolboxRef(archive=ROOTFS))
    try:
        ws_a = DirectoryWorkspaceHandle(base, "ws-a", handle_id="ws-a")
        ws_b = DirectoryWorkspaceHandle(base, "ws-b", handle_id="ws-b")
        ws_a2 = DirectoryWorkspaceHandle(base, "ws-a2", handle_id="ws-a2")
        scope_a = _scope("task-A", "call-A1", "node-A", workspace=ws_a, visit=1)
        scope_b = _scope("task-B", "call-B1", "node-B", workspace=ws_b, visit=1)
        sandbox_a = await container_a.open_call(scope_a, plugin_server=server_a)
        sandbox_b = await container_b.open_call(scope_b, plugin_server=server_b)
        proxy_a = sandbox_a.plugin_channel
        proxy_b = sandbox_b.plugin_channel
        assert proxy_a is not None and proxy_b is not None
        assert proxy_a.directory != proxy_b.directory
        assert stat.S_IMODE(proxy_a.directory.stat().st_mode) == 0o700
        assert stat.S_IMODE(proxy_a.socket_path.stat().st_mode) == 0o600
        assert proxy_a.token != proxy_b.token
        assert proxy_a.directory.stat().st_uid == os.geteuid()
        code = (
            "import json, os; from container.agent.client.proxy import get_client; "
            "print(json.dumps({'result': get_client().plugin('probe').ping('hello'), "
            "'env': sorted(k for k in os.environ if k.startswith('AGENT_'))}))"
        )
        res_a = await sandbox_a.exec(["python3", "-c", code])
        res_b = await sandbox_b.exec(["python3", "-c", code])
        assert res_a.success, res_a.stderr
        assert res_b.success, res_b.stderr
        data_a = json.loads(res_a.stdout)
        data_b = json.loads(res_b.stdout)
        assert data_a["result"]["pong"] == "hello"
        assert data_a["result"]["task_id"] == "task-A" and data_a["result"]["node_id"] == "node-A"
        assert data_a["env"] == ["AGENT_CALL_CAPABILITY", "AGENT_CLIENT_SOCKET"]
        assert data_a["result"]["store"] is False and data_a["result"]["fence"] is False
        assert data_b["result"]["task_id"] == "task-B" and data_b["result"]["node_id"] == "node-B"
        assert plugin_a.calls == ["hello"]
        code_cross = (
            "from container.agent.client.proxy import get_client\n"
            "try:\n"
            "    get_client().plugin('marker_a').probe()\n"
            "    print('ALLOWED')\n"
            "except Exception as exc:\n"
            "    print(type(exc).__name__)\n"
        )
        cross = await sandbox_b.exec(["python3", "-c", code_cross])
        assert "KeyError" in cross.stdout and plugin_a.calls == ["hello"]
        assert plugin_b.calls == ["hello"]
        code_path = (
            "import os, socket\n"
            "s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)\n"
            "try:\n"
            f"    s.connect({str(proxy_a.socket_path)!r})\n"
            "    print('CONNECTED')\n"
            "except Exception as exc:\n"
            "    print(type(exc).__name__)\n"
        )
        path_attempt = await sandbox_b.exec(["python3", "-c", code_path])
        assert "CONNECTED" not in path_attempt.stdout
        scope_a2 = _scope("task-A", "call-A2", "node-A2", workspace=ws_a2, visit=2)
        sandbox_a2 = await container_a.open_call(scope_a2, plugin_server=server_a)
        proxy_a2 = sandbox_a2.plugin_channel
        assert proxy_a2 is not None and proxy_a2.socket_path != proxy_a.socket_path
        res_a2 = await sandbox_a2.exec(["python3", "-c", code])
        assert res_a2.success, res_a2.stderr
        data_a2 = json.loads(res_a2.stdout)
        assert data_a2["result"]["node_id"] == "node-A2" and data_a2["result"]["visit"] == 2
        assert data_a2["result"]["call_id"] == "call-A2"
        spoof = await asyncio.to_thread(_raw_call, proxy_a2.socket_path, {
            "plugin": "probe", "method": "ping", "args": ["spoof"], "kwargs": {},
            "capability": proxy_a2.token, "node_id": "node-A",
        })
        assert spoof["ok"] is False and spoof["error_type"] == "PermissionError"
        assert not proxy_a2.caller_check.active
        sandbox_no = await container_a.open_call(
            _scope("task-A", "call-no", "node-no", workspace=ws_a, visit=3), plugin_server=server_a)
        proxy_no = sandbox_no.plugin_channel
        no_token = await asyncio.to_thread(_raw_call, proxy_no.socket_path, {
            "plugin": "probe", "method": "ping", "args": ["none"], "kwargs": {},
        })
        assert no_token["ok"] is False and no_token["error_type"] == "PermissionError"
        assert not proxy_no.caller_check.active
        sandbox_bad = await container_a.open_call(
            _scope("task-A", "call-bad", "node-bad", workspace=ws_a, visit=4), plugin_server=server_a)
        proxy_bad = sandbox_bad.plugin_channel
        bad_token = await asyncio.to_thread(_raw_call, proxy_bad.socket_path, {
            "plugin": "probe", "method": "ping", "args": ["bad"], "kwargs": {},
            "capability": "wrong-token",
        })
        assert bad_token["ok"] is False and bad_token["error_type"] == "PermissionError"
        assert not proxy_bad.caller_check.active
        old_token = proxy_a.token
        old_socket = proxy_a.socket_path
        old_dir = proxy_a.directory
        await sandbox_a.close()
        await sandbox_b.close()
        await sandbox_a2.close()
        await sandbox_no.close()
        await sandbox_bad.close()
        assert not old_socket.exists() and not old_dir.exists()
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as reconnect:
            with pytest.raises(OSError):
                reconnect.connect(str(old_socket))
        sandbox_new = await container_a.open_call(
            _scope("task-A", "call-new", "node-new", workspace=ws_a, visit=5), plugin_server=server_a)
        proxy_new = sandbox_new.plugin_channel
        replay = await asyncio.to_thread(_raw_call, proxy_new.socket_path, {
            "plugin": "probe", "method": "ping", "args": ["replay"], "kwargs": {},
            "capability": old_token,
        })
        assert replay["ok"] is False and replay["error_type"] == "PermissionError"
        assert not proxy_new.caller_check.active
        await sandbox_new.close()
        plain_scope = _scope("task-A", "call-plain", "node-plain", workspace=ws_a, visit=6)
        plain = await container_a.open_call(plain_scope)
        assert plain.plugin_channel is None
        plain_code = (
            "import os, json; print(json.dumps({'env': [k for k in os.environ if k.startswith('AGENT_')], "
            "'agent': os.path.exists('/tmp/agent'), 'overlay': os.path.exists('/tmp/agent-client')}))"
        )
        plain_res = await plain.exec(["python3", "-c", plain_code])
        assert plain_res.success, plain_res.stderr
        plain_data = json.loads(plain_res.stdout)
        assert plain_data == {"env": [], "agent": False, "overlay": False}
        await plain.close()
    finally:
        await container_a.close()
        await container_b.close()
        server_a.close()
        server_b.close()



def _start_http_probe() -> tuple[socket.socket, int, threading.Thread, threading.Event]:
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(("127.0.0.1", 0))
    server.listen(4)
    port = int(server.getsockname()[1])
    stop = threading.Event()
    def serve() -> None:
        server.settimeout(0.2)
        while not stop.is_set():
            try:
                conn, _ = server.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                conn.recv(2048)
                conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK")
            finally:
                conn.close()
    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    return server, port, thread, stop


@pytest.mark.skipif(os.geteuid() == 0, reason="需要真实非 root 用户命名空间")
@pytest.mark.skipif(not ROOTFS.is_file(), reason="缺少 agent-core toolbox rootfs")
async def test_real_non_root_bwrap_plugin_only_forces_network_none_and_readonly_workspace() -> None:
    base = Path(tempfile.mkdtemp(prefix="t51-plugin-only-"))
    (base / "containers").mkdir(mode=0o700)
    (base / "ws").mkdir(mode=0o700)
    server_socket, port, server_thread, stop_server = _start_http_probe()
    policy = RuntimePolicy(base_dir=str(base / "containers"))
    task_server = TaskServer("task-plugin-only")
    task_server.start()
    plugin = probe()
    task_server.register(plugin, "probe")
    container = TaskContainer("task-plugin-only", runtime_policy=policy)
    await container.start(rootfs_ref=ToolboxRef(archive=ROOTFS))
    try:
        workspace = DirectoryWorkspaceHandle(base, "ws", handle_id="ws-plugin-only")
        scope = replace(
            _scope("task-plugin-only", "call-plugin-only", "node-plugin-only", workspace=workspace, visit=1),
            network=NetworkPolicy.SHARED_BACKEND, plugin_only=True,
        )
        sandbox = await container.open_call(scope, plugin_server=task_server)
        try:
            assert sandbox.plugin_channel is not None
            code = (
                "import json, urllib.request; from container.agent.client.proxy import get_client\n"
                "result = get_client().plugin('probe').ping('plugin-only')\n"
                "echo = get_client().plugin('probe').echo(method='POST', plugin='x', timeout=5)\n"
                "echo_timeout = get_client().plugin('probe').echo_timeout(timeout=7)\n"
                "net_ok = False; net_error = ''\n"
                "try:\n"
                f"    with urllib.request.urlopen('http://127.0.0.1:{port}/', timeout=1.0) as r:\n"
                "        net_ok = True; r.read()\n"
                "except Exception as exc:\n"
                "    net_error = type(exc).__name__\n"
                "write_ok = False; write_error = ''\n"
                "try:\n"
                "    open('/workspace/plugin-only-write.txt', 'w').write('x')\n"
                "    write_ok = True\n"
                "except Exception as exc:\n"
                "    write_error = type(exc).__name__\n"
                "print(json.dumps({'result': result, 'echo': echo, 'echo_timeout': echo_timeout, "
                "'net_ok': net_ok, 'net_error': net_error, 'write_ok': write_ok, 'write_error': write_error}))\n"
            )
            res = await sandbox.exec(["python3", "-c", code])
            assert res.success, res.stderr + res.error
            data = json.loads(res.stdout)
            assert data["result"]["pong"] == "plugin-only"
            assert data["result"]["task_id"] == "task-plugin-only"
            assert data["result"]["node_id"] == "node-plugin-only"
            assert data["result"]["call_id"] == "call-plugin-only"
            assert data["echo"] == {"method": "POST", "plugin": "x", "timeout": 5}
            assert data["echo_timeout"] == {"timeout": 7}
            assert data["net_ok"] is False and data["net_error"]
            assert data["write_ok"] is False and data["write_error"]
            assert res.extra["network"] == "none"
            assert res.extra["plugin_only"] == "1"
            assert plugin.calls == ["plugin-only"]
            # 普通模式同一 plugin-only 通道/工作区仍不受影响：非 plugin_only scope 继续 write 可写、网络策略按调用声明。
            normal_scope = _scope("task-plugin-only", "call-normal", "node-normal", workspace=workspace, visit=2)
            normal = await container.open_call(normal_scope, plugin_server=task_server)
            try:
                normal_code = (
                    "import json; from container.agent.client.proxy import get_client\n"
                    "get_client().plugin('probe').ping('normal')\n"
                    "open('/workspace/normal-write.txt', 'w').write('x')\n"
                    "print(json.dumps({'wrote': True}))\n"
                )
                normal_res = await normal.exec(["python3", "-c", normal_code])
                assert normal_res.success, normal_res.stderr + normal_res.error
                assert json.loads(normal_res.stdout)["wrote"] is True
                assert normal_res.extra["network"] == "none"
                assert normal_res.extra["plugin_only"] == ""
                assert plugin.calls == ["plugin-only", "normal"]
            finally:
                await normal.close()
        finally:
            await sandbox.close()
    finally:
        await container.close()
        task_server.close()
        stop_server.set()
        server_socket.close()
        try:
            server_thread.join(timeout=2.0)
        except Exception:
            pass


__all__ = []
