"""内置用例脚本：采集模块超时演示。

脚本本身运行较久并忽略 SIGTERM（只对 SIGKILL 生效），
用来验证调度器超时后必须终止命令及其子进程、名额在全部退出后才释放。
"""
import os
import signal
import sys
import time

# 忽略 SIGTERM：模拟卡死进程，验证调度器最终 SIGKILL 整个进程组
signal.signal(signal.SIGTERM, signal.SIG_IGN)

# 再拉起一个同样忽略 SIGTERM 的子进程，验证子进程一并被回收
child_pid = os.fork()
if child_pid == 0:
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    while True:
        time.sleep(60)

print(f"[collect_timeout] 父进程 {os.getpid()} 已拉起子进程 {child_pid}", flush=True)
# 正常情况下 60 秒才结束；调度器应在用例时限内将其超时杀掉
for i in range(60):
    print(f"[collect_timeout] 采集中... {i}s", flush=True)
    time.sleep(1)
os.waitpid(child_pid, 0)
sys.exit(0)
