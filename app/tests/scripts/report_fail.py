"""内置用例脚本：上报模块断言失败（退出码 1）。"""
import sys
import time


def main() -> int:
    time.sleep(0.2)
    print("[report_fail] 上报模块自检：发送批次 100 条")
    print("[report_fail] 断言：服务端确认数 == 100 ...")
    print("AssertionError: 实际确认数 97，缺少 3 条上报确认", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
