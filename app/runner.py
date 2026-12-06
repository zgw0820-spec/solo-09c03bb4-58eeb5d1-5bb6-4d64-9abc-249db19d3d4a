"""子进程执行器：新进程组启动，超时终止命令及其全部子进程。"""
from __future__ import annotations

import asyncio
import os
import signal
import time
from dataclasses import dataclass

TERM_GRACE_SECONDS = 2.0
OUTPUT_LIMIT = 8192


@dataclass
class RunResult:
    case_id: str
    command: list[str]
    started_at: float
    finished_at: float
    duration: float
    exit_code: int | None
    timed_out: bool
    killed_pids: list[int]
    stdout: str
    stderr: str
    status: str  # passed / failed / timeout

    def to_dict(self) -> dict:
        return {
            "case_id": self.case_id,
            "command": self.command,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "duration": round(self.duration, 3),
            "exit_code": self.exit_code,
            "timed_out": self.timed_out,
            "killed_pids": self.killed_pids,
            "stdout": self.stdout,
            "stderr": self.stderr,
            "status": self.status,
        }


def _truncate(text: str) -> str:
    if len(text) <= OUTPUT_LIMIT:
        return text
    head = text[: OUTPUT_LIMIT // 2]
    tail = text[-OUTPUT_LIMIT // 2 :]
    return f"{head}\n...[输出过长，已截断]...\n{tail}"


async def run_command(
    case_id: str,
    command: list[str],
    timeout: float,
    on_event=None,
    env: dict | None = None,
) -> RunResult:
    """执行命令；超时则 SIGTERM 后 SIGKILL 整个进程组，等全部退出才返回。

    env: 追加到子进程的环境变量（在 os.environ 之上覆盖），冒烟用例不传则行为不变。
    """
    started = time.monotonic()
    loop = asyncio.get_running_loop()

    child_env = None
    if env:
        child_env = {**os.environ, **env}

    # 新会话 -> 独立进程组，组首进程 pid == pgid，子进程同组
    proc = await asyncio.create_subprocess_exec(
        *command,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        start_new_session=True,
        env=child_env,
    )
    pgid = os.getpgid(proc.pid)
    if on_event:
        on_event("dispatch", f"启动 {case_id}（进程组 {pgid}）: {' '.join(command)}")

    timed_out = False
    killed_pids: list[int] = []
    try:
        await asyncio.wait_for(proc.wait(), timeout=timeout)
    except asyncio.TimeoutError:
        timed_out = True
        if on_event:
            on_event("timeout", f"{case_id} 超过 {timeout}s 时限，终止进程组 {pgid}")
        killed_pids = await _kill_process_group(pgid, proc, on_event, case_id)

    # 确保管道已关闭、子进程完全回收（全部退出才腾出名额）
    stdout_b, stderr_b = await proc.communicate()
    finished = time.monotonic()

    stdout = _truncate(stdout_b.decode(errors="replace"))
    stderr = _truncate(stderr_b.decode(errors="replace"))

    if timed_out:
        status = "timeout"
    elif proc.returncode == 0:
        status = "passed"
    else:
        status = "failed"

    return RunResult(
        case_id=case_id,
        command=command,
        started_at=started,
        finished_at=finished,
        duration=finished - started,
        exit_code=proc.returncode,
        timed_out=timed_out,
        killed_pids=killed_pids,
        stdout=stdout,
        stderr=stderr,
        status=status,
    )


async def _kill_process_group(pgid, proc, on_event, case_id) -> list[int]:
    """SIGTERM 宽限后 SIGKILL 整个进程组，轮询直到组内进程全部退出。"""
    killed: list[int] = []

    def _alive_pids() -> list[int]:
        pids: list[int] = []
        for name in os.listdir("/proc"):
            if not name.isdigit():
                continue
            pid = int(name)
            try:
                if os.getpgid(pid) == pgid:
                    pids.append(pid)
            except (ProcessLookupError, PermissionError):
                continue
        return pids

    try:
        os.killpg(pgid, signal.SIGTERM)
        if on_event:
            on_event("kill", f"{case_id} 已向进程组 {pgid} 发送 SIGTERM")
    except ProcessLookupError:
        return killed

    # 等待宽限期，每 100ms 检查一次
    deadline = asyncio.get_running_loop().time() + TERM_GRACE_SECONDS
    while asyncio.get_running_loop().time() < deadline:
        await asyncio.sleep(0.1)
        if not _alive_pids():
            break

    survivors = _alive_pids()
    if survivors:
        try:
            os.killpg(pgid, signal.SIGKILL)
            killed.extend(survivors)
            if on_event:
                on_event(
                    "kill",
                    f"{case_id} SIGTERM 未退出，SIGKILL 强制回收: {survivors}",
                )
        except ProcessLookupError:
            pass

    # 全部退出才返回：轮询确认进程组已不存在
    for _ in range(50):
        if not _alive_pids():
            break
        await asyncio.sleep(0.05)

    if proc.returncode is None:
        await proc.wait()
    return killed
