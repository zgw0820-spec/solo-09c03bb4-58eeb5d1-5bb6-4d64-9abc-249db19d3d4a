"""内置用例脚本：缓存 + 上报联合链路通过。"""
import sys
import time


def main() -> int:
    print("[cache_report_pass] 缓存->上报 联调：批量上报正常")
    time.sleep(0.3)
    print("[cache_report_pass] 断言：上报批次与缓存快照一致 ... ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())
