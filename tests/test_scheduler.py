"""调度器测试：可行性规划、超时补测、断言熔断、放行判定。"""
import asyncio
import sys

import pytest

import app.scheduler as scheduler_mod
from app.scheduler import RoundManager, _min_cover_len
from app.tests.registry import REGISTRY, TestCase


async def _wait(rd):
    await rd._task
    return rd.to_dict()


def test_min_cover_logic():
    cases = list(REGISTRY.values())
    # 三模块全覆盖：至少需要 2 条（任意单条最多覆盖 2 个模块）
    need = _min_cover_len(frozenset({"collect", "cache", "report"}), cases)
    assert need == 2
    assert _min_cover_len(frozenset(), cases) == 0


async def test_infeasible_round_lists_missing_modules():
    # 只给 1 次额度却选 3 个模块：任意单条最多覆盖 2 个，无法补齐
    manager = RoundManager()
    rd = manager.start_round(["collect", "cache", "report"], 1)
    d = await _wait(rd)
    assert d["status"] == "failed"
    assert set(d["missing_at_finish"])
    kinds = [e["kind"] for e in d["events"]]
    assert "infeasible" in kinds
    assert "缺测模块" in d["reason"]
    # 可行性不满足时一条都不应启动
    assert d["started_count"] == 0


async def test_timeout_then_retest_covers_collect():
    """采集超时演示用例先跑（被杀、不计覆盖），随后补测用例通过覆盖采集。"""
    manager = RoundManager()
    rd = manager.start_round(["collect"], 3)
    d = await _wait(rd)
    assert d["status"] == "passed"
    assert "collect" in d["covered_modules"]
    assert "collect-timeout-001" in d["timeout_case_ids"]
    timeout_result = next(r for r in d["results"] if r["case_id"] == "collect-timeout-001")
    assert timeout_result["timed_out"] is True
    assert timeout_result["killed_pids"], "超时后应回收进程组内残留进程"
    # 补测用例实际启动并通过
    assert "collect-basic-002" in [r["case_id"] for r in d["results"]]
    assert d["started_count"] >= 2


async def test_assertion_failure_blocks_gate():
    """上报模块：断言失败用例先跑，熔断后不再派发，轮次不放行并列出失败用例。"""
    manager = RoundManager()
    rd = manager.start_round(["report"], 5)
    d = await _wait(rd)
    assert d["status"] == "failed"
    assert d["failed_case_ids"] == ["report-assert-001"]
    assert "断言失败用例" in d["reason"]
    # 熔断后不得再启动补测用例
    assert d["started_count"] == 1
    assert "report" not in d["covered_modules"]


async def test_all_three_modules_assertion_fails_gate():
    manager = RoundManager()
    rd = manager.start_round(["collect", "cache", "report"], 8)
    d = await _wait(rd)
    # 上报断言失败 => 本轮整体不放行（符合“没有断言失败才放行”）
    assert d["status"] == "failed"
    assert d["failed_case_ids"] == ["report-assert-001"]


async def test_cache_only_passes():
    manager = RoundManager()
    rd = manager.start_round(["cache"], 3)
    d = await _wait(rd)
    assert d["status"] == "passed"
    assert d["covered_modules"] == ["cache"]
    assert not d["failed_case_ids"]


async def test_max_launches_respected():
    manager = RoundManager()
    rd = manager.start_round(["collect"], 1)
    d = await _wait(rd)
    # 1 次额度：超时用例占掉唯一额度，采集仍缺测，不放行
    assert d["status"] == "failed"
    assert d["started_count"] == 1
    assert "collect" in d["missing_at_finish"]


async def test_parallel_cap_is_two():
    """通过事件时间线核对：同时在途命令数从不超过 2。"""
    manager = RoundManager()
    rd = manager.start_round(["collect", "cache"], 4)
    peak = 0
    while not rd._task.done():
        peak = max(peak, len(rd._in_flight))
        await asyncio.sleep(0.01)
    d = await _wait(rd)
    assert peak <= 2
    assert d["status"] == "passed"


async def test_parallel_actually_runs_two(monkeypatch):
    """两条慢用例必须真正并行（峰值 2，总用时小于串行），且全部退出后名额才释放。"""
    slow_cases = [
        TestCase("slow-a", "慢A", [sys.executable, "-c", "import time; time.sleep(1.0)"], ("collect",), 5.0, 10),
        TestCase("slow-b", "慢B", [sys.executable, "-c", "import time; time.sleep(1.0)"], ("cache",), 5.0, 20),
        TestCase("fast-c", "快C", [sys.executable, "-c", "print('ok')"], ("report",), 5.0, 30),
    ]
    monkeypatch.setattr(scheduler_mod, "all_cases", lambda: slow_cases)
    manager = RoundManager()
    rd = manager.start_round(["collect", "cache"], 2)
    peak = 0
    while not rd._task.done():
        peak = max(peak, len(rd._in_flight))
        await asyncio.sleep(0.02)
    d = await _wait(rd)
    assert peak == 2
    assert d["elapsed_seconds"] < 1.9, "两条 1s 用例并行，总用时应小于串行的 2s"
    assert d["status"] == "passed"
    assert d["started_count"] == 2
