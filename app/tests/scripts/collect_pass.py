"""内置用例脚本：采集模块快速通过。"""
import sys
import time


def main() -> int:
    print("[collect_pass] 采集模块自检：采样点读取正常")
    time.sleep(0.2)
    print("[collect_pass] 断言：采样条数 == 10 ... ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())
