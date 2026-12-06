"""内置用例脚本：缓存模块慢速通过（耗时约 1 秒，用于观察并行与排队）。"""
import sys
import time


def main() -> int:
    for i in range(5):
        print(f"[slow_cache_pass] 缓存压测 {i + 1}/5", flush=True)
        time.sleep(0.2)
    print("[slow_cache_pass] 断言：压测期间无脏数据 ... ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())
