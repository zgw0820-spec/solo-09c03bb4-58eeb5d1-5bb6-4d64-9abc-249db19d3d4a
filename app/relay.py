"""上报联调：两条内置用例并行实跑，各占一个本机回环接收端与临时端口。

规则实现：
- 每路用例先起一个绑在 127.0.0.1 临时端口的 HTTP 接收端；
- 接收端必须真实响应 HTTP 就绪探测（不是只看端口在监听）才启动本路命令；
- 两路命令发送不同批次：接收端核对批次号与内容，命令核对回执批次号，两边都对才算通过；
- 就绪探测超时 -> 标记环境未就绪，跳过本路命令，另一路照常跑；
- 命令超时仍由执行器回收整个进程组；
- 用例跑完或准备失败都先关闭接收端、释放端口，本路才结束（腾出名额）；
- 联调与冒烟共用轮次名额（RoundManager 单轮次槽位），最多并行两条。
"""
from __future__ import annotations

import asyncio
import json
import sys
import time
import uuid
from dataclasses import dataclass

from .runner import run_command
from .tests.registry import SCRIPT_DIR

MAX_PARALLEL = 2
READY_TIMEOUT = 2.0   # 接收端就绪探测总时限（秒）
PROBE_TIMEOUT = 0.3   # 单次探测请求时限（秒）
PROBE_INTERVAL = 0.05  # 探测间隔（秒）
MAX_HEADER_BYTES = 16384
MAX_BODY_BYTES = 262144

STATUS_LABELS = {
    "pending": "等待",
    "preparing": "准备中",
    "running": "运行中",
    "passed": "通过",
    "failed": "失败",
    "timeout": "命令超时",
    "env_not_ready": "环境未就绪",
}


async def _probe_health(port: int, timeout: float) -> bool:
    """真实发一次 HTTP GET /health 并校验 200，而不是只看端口能否连通。"""
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection("127.0.0.1", port), timeout
        )
    except (OSError, asyncio.TimeoutError):
        return False
    try:
        writer.write(
            b"GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"
        )
        await asyncio.wait_for(writer.drain(), timeout)
        status_line = await asyncio.wait_for(reader.readline(), timeout)
        return b" 200 " in status_line
    except (OSError, asyncio.TimeoutError):
        return False
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except OSError:
            pass


class RelayReceiver:
    """本机回环接收端：核对上报批次号与内容，返回带批次号的回执。

    stuck=True 时只监听不处理任何请求，模拟“已监听却未就绪”的环境。
    """

    def __init__(
        self,
        case_id: str,
        expected_batch_id: str,
        expected_items: list,
        stuck: bool = False,
    ):
        self.case_id = case_id
        self.expected_batch_id = expected_batch_id
        self.expected_items = expected_items
        self.stuck = stuck
        self.port: int | None = None
        self.received: list[dict] = []
        self.verify_ok: bool | None = None
        self.verify_detail = ""
        self.last_receipt: dict | None = None
        self._server: asyncio.AbstractServer | None = None
        self._handlers: set[asyncio.Task] = set()

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._on_conn, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]

    async def wait_ready(self, timeout: float) -> bool:
        """在时限内反复做 HTTP 就绪探测；能处理请求才返回 True。"""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                return False
            if await _probe_health(self.port, min(PROBE_TIMEOUT, remaining)):
                return True
            await asyncio.sleep(PROBE_INTERVAL)

    async def close(self) -> None:
        """关闭监听、回收在途连接，端口随之释放。"""
        if self._server is None:
            return
        self._server.close()
        await self._server.wait_closed()
        self._server = None
        for task in list(self._handlers):
            task.cancel()
        if self._handlers:
            await asyncio.gather(*self._handlers, return_exceptions=True)

    def _on_conn(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.create_task(self._handle(reader, writer))
        self._handlers.add(task)
        task.add_done_callback(self._handlers.discard)

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            if self.stuck:
                # 已监听但不处理任何请求：连接挂着，永不响应
                await asyncio.sleep(3600)
                return
            request = await _read_request(reader)
            if request is None:
                return
            method, path, body = request
            if method == "GET" and path == "/health":
                await _respond(writer, 200, {"ok": True})
            elif method == "POST" and path == "/report":
                await self._handle_report(writer, body)
            else:
                await _respond(writer, 404, {"error": "not found"})
        except (ConnectionResetError, BrokenPipeError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass

    async def _handle_report(self, writer: asyncio.StreamWriter, body: bytes) -> None:
        try:
            payload = json.loads(body.decode("utf-8"))
        except (ValueError, UnicodeDecodeError) as exc:
            self.verify_ok = False
            self.verify_detail = f"请求体不是合法 JSON: {exc}"
            await _respond(writer, 400, {"status": "error", "detail": self.verify_detail})
            return

        batch_id = payload.get("batch_id")
        items = payload.get("items")
        self.received.append({"batch_id": batch_id, "items": items})
        count = len(items) if isinstance(items, list) else 0

        problems = []
        if batch_id != self.expected_batch_id:
            problems.append(f"批次号不符：期望 {self.expected_batch_id}，实收 {batch_id}")
        if items != self.expected_items:
            problems.append("内容不符：实收条目与期望批次不一致")
        if problems:
            self.verify_ok = False
            self.verify_detail = "；".join(problems)
            receipt = {
                "status": "mismatch",
                "batch_id": batch_id,
                "received": count,
                "detail": self.verify_detail,
            }
        else:
            self.verify_ok = True
            self.verify_detail = f"批次号与内容核对一致（{count} 条）"
            receipt = {"status": "ok", "batch_id": batch_id, "received": count}
        self.last_receipt = receipt
        await _respond(writer, 200, receipt)


async def _read_request(reader: asyncio.StreamReader) -> tuple[str, str, bytes] | None:
    data = b""
    while b"\r\n\r\n" not in data:
        chunk = await reader.read(4096)
        if not chunk:
            return None
        data += chunk
        if len(data) > MAX_HEADER_BYTES:
            return None
    head, rest = data.split(b"\r\n\r\n", 1)
    lines = head.decode("latin-1").split("\r\n")
    parts = lines[0].split(" ", 2)
    if len(parts) < 2:
        return None
    method, path = parts[0], parts[1]
    headers = {}
    for line in lines[1:]:
        key, _, value = line.partition(":")
        headers[key.strip().lower()] = value.strip()
    try:
        length = min(int(headers.get("content-length") or "0"), MAX_BODY_BYTES)
    except ValueError:
        return None
    body = rest
    while len(body) < length:
        chunk = await reader.read(length - len(body))
        if not chunk:
            break
        body += chunk
    return method, path, body[:length]


async def _respond(writer: asyncio.StreamWriter, status: int, payload: dict) -> None:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    reason = {200: "OK", 400: "Bad Request", 404: "Not Found"}.get(status, "OK")
    head = (
        f"HTTP/1.1 {status} {reason}\r\n"
        f"Content-Type: application/json; charset=utf-8\r\n"
        f"Content-Length: {len(body)}\r\n"
        f"Connection: close\r\n\r\n"
    ).encode("latin-1")
    writer.write(head + body)
    await writer.drain()


@dataclass(frozen=True)
class RelayCaseDef:
    id: str
    title: str
    command: list[str]
    batch_id: str
    items: tuple
    timeout: float
    ready_timeout: float = READY_TIMEOUT


def _relay_script() -> str:
    return str(SCRIPT_DIR / "relay_report.py")


# 两条内置联调用例：同一上报脚本，但批次号与内容不同
RELAY_CASES: tuple[RelayCaseDef, ...] = (
    RelayCaseDef(
        id="relay-alpha",
        title="联调 A 路：网关指标批次上报",
        command=[sys.executable or "python3", _relay_script()],
        batch_id="BATCH-ALPHA-001",
        items=(
            {"metric": "gateway.requests", "value": 1823, "ts": "2026-12-06T00:00:01Z"},
            {"metric": "gateway.errors", "value": 2, "ts": "2026-12-06T00:00:01Z"},
            {"metric": "gateway.latency_p99_ms", "value": 143, "ts": "2026-12-06T00:00:01Z"},
        ),
        timeout=10.0,
    ),
    RelayCaseDef(
        id="relay-beta",
        title="联调 B 路：审计事件批次上报",
        command=[sys.executable or "python3", _relay_script()],
        batch_id="BATCH-BETA-002",
        items=(
            {"event": "config.reload", "actor": "ops", "ts": "2026-12-06T00:00:02Z"},
            {"event": "route.publish", "actor": "ci", "ts": "2026-12-06T00:00:03Z"},
        ),
        timeout=10.0,
    ),
)

# 演示场景：两路正常 / 一路已监听却未就绪
RELAY_SCENARIOS = {
    "both_ok": {"label": "两路正常", "stuck_cases": ()},
    "one_not_ready": {"label": "一路已监听却未就绪（B 路）", "stuck_cases": ("relay-beta",)},
}


class RelayCaseState:
    """单路联调的实时状态（供页面轮询）。"""

    def __init__(self, case_def: RelayCaseDef):
        self.case_id = case_def.id
        self.title = case_def.title
        self.batch_id = case_def.batch_id
        self.items = list(case_def.items)
        self.timeout = case_def.timeout
        self.ready_timeout = case_def.ready_timeout
        self.port: int | None = None
        self.status = "pending"  # pending/preparing/running/passed/failed/timeout/env_not_ready
        self.failure_stage: str | None = None
        self.receiver_ready = False
        self.receiver_verify_ok: bool | None = None
        self.receiver_verify_detail = ""
        self.receiver_received: list = []
        self.receipt: dict | None = None
        self.command: dict | None = None
        self.started_at = time.monotonic()
        self.finished_at: float | None = None

    def to_dict(self) -> dict:
        end = self.finished_at if self.finished_at is not None else time.monotonic()
        return {
            "case_id": self.case_id,
            "title": self.title,
            "batch_id": self.batch_id,
            "items": self.items,
            "timeout": self.timeout,
            "ready_timeout": self.ready_timeout,
            "port": self.port,
            "status": self.status,
            "status_label": STATUS_LABELS.get(self.status, self.status),
            "failure_stage": self.failure_stage,
            "receiver": {
                "ready": self.receiver_ready,
                "verify_ok": self.receiver_verify_ok,
                "verify_detail": self.receiver_verify_detail,
                "received": self.receiver_received,
            },
            "receipt": self.receipt,
            "command": self.command,
            "duration": round(end - self.started_at, 3),
        }


async def run_relay_case(
    case_def: RelayCaseDef,
    state: RelayCaseState,
    stuck: bool,
    on_event,
) -> None:
    """跑一路联调：起接收端 -> 就绪探测 -> 启动命令 -> 双向核对 -> 关接收端释放端口。"""
    state.status = "preparing"
    receiver = RelayReceiver(
        case_def.id, case_def.batch_id, list(case_def.items), stuck=stuck
    )
    await receiver.start()
    state.port = receiver.port
    note = "（场景注入：已监听但不处理请求）" if stuck else ""
    on_event(
        "receiver",
        f"{case_def.id} 接收端已监听 http://127.0.0.1:{receiver.port}{note}，开始就绪探测",
    )
    try:
        ready = await receiver.wait_ready(case_def.ready_timeout)
        if not ready:
            state.status = "env_not_ready"
            state.failure_stage = "receiver_ready"
            on_event(
                "notready",
                f"{case_def.id} 接收端 {case_def.ready_timeout}s 内未能处理 HTTP 请求，"
                f"标记环境未就绪，跳过本路命令",
            )
            return

        state.receiver_ready = True
        state.status = "running"
        on_event(
            "ready",
            f"{case_def.id} 接收端就绪，启动本路命令"
            f"（批次 {case_def.batch_id}，{len(case_def.items)} 条，时限 {case_def.timeout}s）",
        )
        env = {
            "RELAY_URL": f"http://127.0.0.1:{receiver.port}",
            "RELAY_BATCH_ID": case_def.batch_id,
            "RELAY_ITEMS": json.dumps(list(case_def.items), ensure_ascii=False),
        }
        result = await run_command(
            case_def.id,
            list(case_def.command),
            case_def.timeout,
            on_event=on_event,
            env=env,
        )
        state.command = result.to_dict()
        # 命令读到回执时接收端已完成核对，此处汇总双向结果
        state.receiver_received = [r["batch_id"] for r in receiver.received]
        state.receiver_verify_ok = receiver.verify_ok
        state.receiver_verify_detail = receiver.verify_detail
        state.receipt = receiver.last_receipt

        if result.timed_out:
            state.status = "timeout"
            state.failure_stage = "command_timeout"
        elif result.exit_code != 0:
            state.status = "failed"
            state.failure_stage = "command_exit"
        elif receiver.verify_ok is not True:
            state.status = "failed"
            state.failure_stage = "receiver_verify"
        else:
            state.status = "passed"
        on_event(
            "finish",
            f"{case_def.id} 结束：{STATUS_LABELS[state.status]}，命令退出码 {result.exit_code}",
        )
    finally:
        # 跑完或准备失败都要先关掉接收端、释放端口，本路才算结束（名额随后腾出）
        await receiver.close()
        state.finished_at = time.monotonic()
        on_event(
            "receiver",
            f"{case_def.id} 接收端已关闭，端口 {state.port} 已释放，本路名额腾出",
        )


class RelayRound:
    """一轮上报联调：两条内置用例并行，与冒烟轮次共用一个轮次槽位。"""

    kind = "relay"

    def __init__(self, scenario: str):
        self.id = uuid.uuid4().hex[:12]
        self.scenario = scenario
        self.scenario_label = RELAY_SCENARIOS[scenario]["label"]
        self.status = "running"  # running / passed / failed
        self.reason = ""
        self.started_at = time.monotonic()
        self.finished_at: float | None = None
        self.settled = False
        self.events: list[dict] = []
        self.states = [RelayCaseState(d) for d in RELAY_CASES]
        self._task: asyncio.Task | None = None

    def log(self, kind: str, message: str) -> None:
        self.events.append(
            {"at": round(time.monotonic() - self.started_at, 3), "kind": kind, "message": message}
        )

    def elapsed(self) -> float:
        end = self.finished_at if self.finished_at is not None else time.monotonic()
        return round(end - self.started_at, 3)

    async def run(self) -> None:
        stuck = set(RELAY_SCENARIOS[self.scenario]["stuck_cases"])
        self.log(
            "start",
            f"上报联调开始：场景「{self.scenario_label}」，两路用例并行（上限 {MAX_PARALLEL}），"
            f"各占独立回环接收端与临时端口",
        )
        await asyncio.gather(
            *(
                self._run_guarded(case_def, state, case_def.id in stuck)
                for case_def, state in zip(RELAY_CASES, self.states)
            )
        )

        problems = []
        for st in self.states:
            if st.status != "passed":
                problems.append(f"{st.case_id} {STATUS_LABELS.get(st.status, st.status)}")
        if problems:
            self.status = "failed"
            self.reason = "；".join(problems) + "，联调未通过"
        else:
            self.status = "passed"
            self.reason = "两路接收端与命令双向核对一致，联调通过"
        self.log("gate", self.reason)

    async def _run_guarded(
        self, case_def: RelayCaseDef, state: RelayCaseState, stuck: bool
    ) -> None:
        try:
            await run_relay_case(case_def, state, stuck, self.log)
        except Exception as exc:  # 防御性兜底：单路异常不拖垮整轮
            state.status = "failed"
            state.failure_stage = "internal"
            state.finished_at = time.monotonic()
            self.log("error", f"{case_def.id} 执行异常: {exc!r}")

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "kind": self.kind,
            "scenario": self.scenario,
            "scenario_label": self.scenario_label,
            "status": self.status,
            "reason": self.reason,
            "elapsed_seconds": self.elapsed(),
            "max_parallel": MAX_PARALLEL,
            "settled": self.settled,
            "events": list(self.events),
            "cases": [s.to_dict() for s in self.states],
        }
