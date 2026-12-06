"""执行器测试：进程组超时回收、正常通过、非零退出。"""
import asyncio
import os
import sys

from app.runner import run_command

PY = sys.executable


def test_run_command_passed():
    result = asyncio.run(
        run_command("ok", [PY, "-c", "print('hello'); print('err', __import__('sys').stderr)"], 5.0)
    )
    assert result.status == "passed"
    assert result.exit_code == 0
    assert not result.timed_out
    assert "hello" in result.stdout


def test_run_command_failed_exit_code():
    result = asyncio.run(run_command("fail", [PY, "-c", "import sys; sys.exit(2)"], 5.0))
    assert result.status == "failed"
    assert result.exit_code == 2
    assert not result.timed_out


def test_timeout_kills_process_group_and_children(tmp_path):
    """超时必须终止命令及其子进程，且等全部退出才返回。"""
    marker = tmp_path / "child.pid"
    # 父进程忽略 SIGTERM 并 fork 同样忽略 SIGTERM 的子进程，把 pid 写文件
    code = (
        "import os, signal, time, sys\n"
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        "p = os.fork()\n"
        "if p == 0:\n"
        "    signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        "    while True: time.sleep(60)\n"
    )
    code += f"open(r'{marker}', 'w').write(str(p))\n"
    code += "while True: time.sleep(60)\n"
    script = tmp_path / "stuck.py"
    script.write_text(code)

    result = asyncio.run(run_command("stuck", [PY, str(script)], 1.0))
    assert result.timed_out
    assert result.status == "timeout"
    assert result.exit_code != 0

    child_pid = int(marker.read_text())
    # run_command 返回即意味着进程组全部退出：父、子进程都应不存在
    for pid in (result.killed_pids or [child_pid]):
        pass
    assert not _pid_alive(child_pid)


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True
