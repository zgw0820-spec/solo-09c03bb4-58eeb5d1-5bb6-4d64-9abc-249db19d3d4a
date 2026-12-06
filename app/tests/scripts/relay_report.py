"""内置联调命令脚本：向本机回环接收端上报一个批次，并核对回执中的批次号。

环境变量（由联调调度器注入）：
- RELAY_URL:      接收端地址（如 http://127.0.0.1:51234）
- RELAY_BATCH_ID: 本路批次号
- RELAY_ITEMS:    批次内容（JSON 数组）
"""
import json
import os
import sys
import urllib.request


def main() -> int:
    url = os.environ.get("RELAY_URL")
    batch_id = os.environ.get("RELAY_BATCH_ID")
    items = json.loads(os.environ.get("RELAY_ITEMS", "[]"))
    if not url or not batch_id:
        print("AssertionError: 缺少 RELAY_URL / RELAY_BATCH_ID 环境变量", file=sys.stderr)
        return 1

    body = json.dumps({"batch_id": batch_id, "items": items}).encode("utf-8")
    print(f"[relay_report] 向 {url}/report 发送批次 {batch_id}（{len(items)} 条）", flush=True)
    req = urllib.request.Request(
        url + "/report", data=body, headers={"Content-Type": "application/json"}
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            receipt = json.loads(resp.read().decode("utf-8"))
    except Exception as exc:
        print(f"AssertionError: 上报请求失败: {exc!r}", file=sys.stderr)
        return 1
    print(f"[relay_report] 收到回执: {json.dumps(receipt, ensure_ascii=False)}", flush=True)

    if receipt.get("status") != "ok":
        print(
            f"AssertionError: 接收端未确认批次: {receipt.get('detail')}",
            file=sys.stderr,
        )
        return 1
    if receipt.get("batch_id") != batch_id:
        print(
            f"AssertionError: 回执批次号 {receipt.get('batch_id')} 与发送批次号 {batch_id} 不一致",
            file=sys.stderr,
        )
        return 1
    print(f"[relay_report] 回执批次号核对一致（{batch_id}），本路通过", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
