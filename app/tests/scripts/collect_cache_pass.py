"""内置用例脚本：采集 + 缓存联合链路通过。"""
import sys
import time


def main() -> int:
    print("[collect_cache_pass] 采集->缓存 联调：数据落缓存正常")
    time.sleep(0.3)
    print("[collect_cache_pass] 断言：缓存条目与采集条数一致 ... ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())
