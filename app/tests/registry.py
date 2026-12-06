"""内置用例注册表。

每条用例：
- id:          唯一标识
- title:       展示名称
- command:     实际执行的命令（实跑子进程，不是模拟）
- modules:     覆盖的模块列表（一条用例可覆盖多个模块）
- timeout:     自带超时时限（秒）
- priority:    派发优先级，数字小者先选（保证样例行为可预测）
"""
from __future__ import annotations

import sys
from dataclasses import dataclass, field
from pathlib import Path

MODULES = ("collect", "cache", "report")
MODULE_LABELS = {
    "collect": "采集",
    "cache": "缓存",
    "report": "上报",
}

SCRIPT_DIR = Path(__file__).resolve().parent / "scripts"


@dataclass(frozen=True)
class TestCase:
    id: str
    title: str
    command: list[str]
    modules: tuple[str, ...]
    timeout: float
    priority: int
    demo_note: str = ""


def _py() -> str:
    return sys.executable or "python3"


def _script(name: str) -> str:
    return str(SCRIPT_DIR / name)


REGISTRY: dict[str, TestCase] = {
    tc.id: tc
    for tc in (
        TestCase(
            id="collect-timeout-001",
            title="采集链路心跳（超时演示用例）",
            command=[_py(), _script("collect_timeout.py")],
            modules=("collect",),
            timeout=2.0,
            priority=10,
            demo_note="脚本运行 60s 且忽略 SIGTERM，用例时限 2s，演示超时后整组进程被杀",
        ),
        TestCase(
            id="report-assert-001",
            title="上报确认数校验（断言失败演示用例）",
            command=[_py(), _script("report_fail.py")],
            modules=("report",),
            timeout=10.0,
            priority=10,
            demo_note="退出码 1，模拟断言失败，本轮直接不予放行",
        ),
        TestCase(
            id="collect-basic-002",
            title="采集基础自检（补测）",
            command=[_py(), _script("collect_pass.py")],
            modules=("collect",),
            timeout=10.0,
            priority=20,
        ),
        TestCase(
            id="cache-basic-002",
            title="缓存基础自检",
            command=[_py(), _script("cache_pass.py")],
            modules=("cache",),
            timeout=10.0,
            priority=20,
        ),
        TestCase(
            id="report-retry-002",
            title="上报重试通道补测",
            command=[_py(), _script("report_pass.py")],
            modules=("report",),
            timeout=10.0,
            priority=20,
        ),
        TestCase(
            id="collect-cache-e2e-003",
            title="采集+缓存联调",
            command=[_py(), _script("collect_cache_pass.py")],
            modules=("collect", "cache"),
            timeout=10.0,
            priority=30,
        ),
        TestCase(
            id="cache-report-e2e-003",
            title="缓存+上报联调",
            command=[_py(), _script("cache_report_pass.py")],
            modules=("cache", "report"),
            timeout=10.0,
            priority=30,
        ),
        TestCase(
            id="cache-stress-004",
            title="缓存慢速压测（约 1 秒）",
            command=[_py(), _script("slow_cache_pass.py")],
            modules=("cache",),
            timeout=10.0,
            priority=40,
        ),
    )
}


def all_cases() -> list[TestCase]:
    return sorted(REGISTRY.values(), key=lambda c: (c.priority, c.id))


def case_payload(tc: TestCase) -> dict:
    return {
        "id": tc.id,
        "title": tc.title,
        "command": tc.command,
        "modules": list(tc.modules),
        "timeout": tc.timeout,
        "priority": tc.priority,
        "demo_note": tc.demo_note,
    }
