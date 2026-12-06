"""API 全链路测试：真实 uvicorn 应用 + 真实子进程执行。"""
import asyncio

import pytest
from httpx import ASGITransport, AsyncClient

from app.main import app


@pytest.mark.asyncio
async def test_meta_endpoint():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as client:
        resp = await client.get("/api/meta")
    assert resp.status_code == 200
    data = resp.json()
    assert {m["id"] for m in data["modules"]} == {"collect", "cache", "report"}
    assert data["max_parallel"] == 2
    assert len(data["cases"]) >= 8


@pytest.mark.asyncio
async def test_full_round_cache_pass_and_polling():
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://t") as client:
        resp = await client.post("/api/rounds", json={"modules": ["cache"], "max_launches": 3})
        assert resp.status_code == 200
        rid = resp.json()["id"]

        final = None
        for _ in range(200):
            r = await client.get(f"/api/rounds/{rid}")
            final = r.json()
            if final["status"] != "running":
                break
            await asyncio.sleep(0.1)

        assert final["status"] == "passed"
        assert final["started_count"] >= 1
        assert final["elapsed_seconds"] > 0
        assert final["covered_modules"] == ["cache"]
        assert final["missing_modules"] == []


@pytest.mark.asyncio
async def test_timeout_retest_round_passes_with_polling():
    """回归：轮询交织下，采集超时后必须补测并最终放行，settled 才是终态。"""
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://t") as client:
        resp = await client.post("/api/rounds", json={"modules": ["collect"], "max_launches": 3})
        rid = resp.json()["id"]

        final = None
        for _ in range(300):
            r = await client.get(f"/api/rounds/{rid}")
            final = r.json()
            # 只有 settled 才代表调度与在途用例全部落定
            if final["settled"]:
                break
            await asyncio.sleep(0.1)

        assert final["settled"] is True
        assert final["status"] == "passed"
        assert "collect-timeout-001" in final["timeout_case_ids"]
        assert final["covered_modules"] == ["collect"]
        assert [r["case_id"] for r in final["results"]] == [
            "collect-timeout-001",
            "collect-basic-002",
        ]
        # 终态只允许出现一次放行 gate
        gates = [e for e in final["events"] if e["kind"] == "gate"]
        assert len(gates) == 1
        assert "放行" in gates[0]["message"]


@pytest.mark.asyncio
async def test_reject_unknown_module():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as client:
        resp = await client.post("/api/rounds", json={"modules": ["nope"], "max_launches": 2})
    assert resp.status_code == 400


@pytest.mark.asyncio
async def test_reject_bad_budget():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as client:
        resp = await client.post("/api/rounds", json={"modules": ["cache"], "max_launches": 0})
    assert resp.status_code == 422
