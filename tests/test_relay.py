"""上报联调测试：接收端核对、回执核对、环境未就绪、进程组回收、轮次名额共用。"""
import asyncio
import dataclasses
import json
import sys
import urllib.request

import pytest
from httpx import ASGITransport, AsyncClient

from app.main import app
from app.relay import RELAY_CASES, RelayCaseState, RelayReceiver, run_relay_case
from app.scheduler import RoundManager


def _post(url: str, payload: dict, timeout: float = 5.0) -> dict:
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode())


async def _post_async(url: str, payload: dict) -> dict:
    # urllib 是同步调用，放线程里跑，避免阻塞接收端所在的事件循环
    return await asyncio.to_thread(_post, url, payload)


async def _assert_port_released(port: int):
    with pytest.raises(OSError):
        await asyncio.open_connection("127.0.0.1", port)


async def test_receiver_verifies_batch_and_content():
    """接收端就绪后可处理请求：核对批次号与内容，回执带批次号。"""
    receiver = RelayReceiver("t", "B-1", [{"a": 1}])
    await receiver.start()
    try:
        assert await receiver.wait_ready(2.0) is True
        url = f"http://127.0.0.1:{receiver.port}"
        receipt = await _post_async(url + "/report", {"batch_id": "B-1", "items": [{"a": 1}]})
        assert receipt["status"] == "ok"
        assert receipt["batch_id"] == "B-1"
        assert receiver.verify_ok is True
    finally:
        await receiver.close()
    await _assert_port_released(receiver.port)


async def test_receiver_rejects_wrong_batch_and_content():
    receiver = RelayReceiver("t", "B-1", [{"a": 1}])
    await receiver.start()
    try:
        assert await receiver.wait_ready(2.0) is True
        url = f"http://127.0.0.1:{receiver.port}"
        bad_id = await _post_async(url + "/report", {"batch_id": "B-2", "items": [{"a": 1}]})
        assert bad_id["status"] == "mismatch"
        assert "批次号不符" in receiver.verify_detail
        bad_items = await _post_async(url + "/report", {"batch_id": "B-1", "items": [{"a": 2}]})
        assert bad_items["status"] == "mismatch"
        assert "内容不符" in receiver.verify_detail
        assert receiver.verify_ok is False
    finally:
        await receiver.close()


async def test_stuck_receiver_listens_but_never_ready():
    """已监听却未就绪：TCP 可连接，但 HTTP 就绪探测超时。"""
    receiver = RelayReceiver("t", "B-1", [], stuck=True)
    await receiver.start()
    port = receiver.port
    # 端口确实在监听（TCP 建连成功）
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    writer.close()
    await writer.wait_closed()
    # 但无法处理 HTTP 请求：就绪探测在时限内失败
    assert await receiver.wait_ready(0.6) is False
    await receiver.close()
    await _assert_port_released(port)


async def test_run_case_passes_and_releases_port():
    """正常一路：命令发批次、核对回执通过，接收端核对一致，结束后端口释放。"""
    case_def = RELAY_CASES[0]
    state = RelayCaseState(case_def)
    events = []
    await run_relay_case(case_def, state, stuck=False, on_event=lambda k, m: events.append(k))
    assert state.status == "passed"
    assert state.receiver_verify_ok is True
    assert state.receipt["batch_id"] == case_def.batch_id
    assert state.receipt["status"] == "ok"
    assert state.command["exit_code"] == 0
    assert "回执批次号核对一致" in state.command["stdout"]
    assert "ready" in events and "finish" in events
    await _assert_port_released(state.port)


async def test_run_case_env_not_ready_skips_command():
    """接收端准备超时：标记环境未就绪，跳过本路命令，接收端关闭、端口释放。"""
    case_def = dataclasses.replace(RELAY_CASES[1], ready_timeout=0.6)
    state = RelayCaseState(case_def)
    await run_relay_case(case_def, state, stuck=True, on_event=lambda k, m: None)
    assert state.status == "env_not_ready"
    assert state.failure_stage == "receiver_ready"
    assert state.command is None  # 命令被跳过
    await _assert_port_released(state.port)


async def test_run_case_command_timeout_reaps_process_group():
    """命令超时仍回收整组进程。"""
    case_def = dataclasses.replace(
        RELAY_CASES[0],
        command=[sys.executable, "-c", "import time; time.sleep(60)"],
        timeout=1.0,
    )
    state = RelayCaseState(case_def)
    await run_relay_case(case_def, state, stuck=False, on_event=lambda k, m: None)
    assert state.status == "timeout"
    assert state.failure_stage == "command_timeout"
    assert state.command["timed_out"] is True
    await _assert_port_released(state.port)


async def test_relay_round_both_ok():
    """两路正常：并行实跑，端口互不相同，批次互不相同，整轮通过。"""
    manager = RoundManager()
    rd = manager.start_relay_round("both_ok")
    await rd._task
    d = rd.to_dict()
    assert d["settled"] is True
    assert d["status"] == "passed"
    assert [c["status"] for c in d["cases"]] == ["passed", "passed"]
    ports = {c["port"] for c in d["cases"]}
    assert len(ports) == 2 and None not in ports
    batch_ids = {c["batch_id"] for c in d["cases"]}
    assert len(batch_ids) == 2  # 两条命令发送不同批次
    for c in d["cases"]:
        assert c["receipt"]["batch_id"] == c["batch_id"]
        assert c["receiver"]["verify_ok"] is True
        # 轮次收尾后两路端口均已释放
        await _assert_port_released(c["port"])


async def test_relay_round_one_not_ready():
    """一路已监听却未就绪：该路标环境未就绪并跳过命令，另一路照常通过。"""
    manager = RoundManager()
    rd = manager.start_relay_round("one_not_ready")
    await rd._task
    d = rd.to_dict()
    assert d["status"] == "failed"
    by_id = {c["case_id"]: c for c in d["cases"]}
    assert by_id["relay-alpha"]["status"] == "passed"
    beta = by_id["relay-beta"]
    assert beta["status"] == "env_not_ready"
    assert beta["failure_stage"] == "receiver_ready"
    assert beta["command"] is None
    assert "环境未就绪" in d["reason"]
    await _assert_port_released(beta["port"])


async def test_relay_and_smoke_share_round_slot():
    """联调与冒烟共用轮次名额：一方未收尾，另一方不得发起。"""
    manager = RoundManager()
    smoke = manager.start_round(["cache"], 2)
    with pytest.raises(RuntimeError):
        manager.start_relay_round("both_ok")
    await smoke._task
    assert smoke.settled

    relay = manager.start_relay_round("both_ok")
    with pytest.raises(RuntimeError):
        manager.start_round(["cache"], 2)
    await relay._task
    assert relay.to_dict()["status"] == "passed"


async def test_api_relay_round_both_ok_and_polling():
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://t") as client:
        resp = await client.post("/api/relay-rounds", json={"scenario": "both_ok"})
        assert resp.status_code == 200
        rid = resp.json()["id"]

        final = None
        for _ in range(200):
            r = await client.get(f"/api/relay-rounds/{rid}")
            final = r.json()
            if final["settled"]:
                break
            await asyncio.sleep(0.1)

        assert final["settled"] is True
        assert final["status"] == "passed"
        assert final["kind"] == "relay"
        assert [c["status"] for c in final["cases"]] == ["passed", "passed"]
        assert len({c["port"] for c in final["cases"]}) == 2


async def test_api_relay_round_one_not_ready():
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://t") as client:
        resp = await client.post("/api/relay-rounds", json={"scenario": "one_not_ready"})
        assert resp.status_code == 200
        rid = resp.json()["id"]

        final = None
        for _ in range(300):
            r = await client.get(f"/api/relay-rounds/{rid}")
            final = r.json()
            if final["settled"]:
                break
            await asyncio.sleep(0.1)

        assert final["status"] == "failed"
        by_id = {c["case_id"]: c for c in final["cases"]}
        assert by_id["relay-alpha"]["status"] == "passed"
        assert by_id["relay-beta"]["status"] == "env_not_ready"
        assert by_id["relay-beta"]["command"] is None


async def test_api_relay_reject_unknown_scenario():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as client:
        resp = await client.post("/api/relay-rounds", json={"scenario": "nope"})
    assert resp.status_code == 400


async def test_api_relay_409_while_smoke_running():
    """冒烟轮次进行中发起联调 -> 409；冒烟放行规则照旧（超时补测后放行）。"""
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://t") as client:
        resp = await client.post("/api/rounds", json={"modules": ["collect"], "max_launches": 3})
        assert resp.status_code == 200
        rid = resp.json()["id"]

        conflict = await client.post("/api/relay-rounds", json={"scenario": "both_ok"})
        assert conflict.status_code == 409

        final = None
        for _ in range(300):
            r = await client.get(f"/api/rounds/{rid}")
            final = r.json()
            if final["settled"]:
                break
            await asyncio.sleep(0.1)
        assert final["settled"] is True
        assert final["status"] == "passed"
        assert final["covered_modules"] == ["collect"]
