"""网关发布前模块测试台：FastAPI 入口。"""
from __future__ import annotations

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

from .scheduler import RoundManager
from .tests.registry import MODULES, MODULE_LABELS, all_cases, case_payload

app = FastAPI(title="网关发布前模块测试台", version="1.0.0")
manager = RoundManager()


class RoundRequest(BaseModel):
    modules: list[str] = Field(..., min_length=1, description="本轮勾选的模块")
    max_launches: int = Field(..., ge=1, le=20, description="本轮命令启动次数上限")


@app.get("/", response_class=HTMLResponse)
async def index() -> str:
    return PAGE_HTML


@app.get("/api/meta")
async def meta() -> dict:
    return {
        "modules": [
            {"id": m, "label": MODULE_LABELS[m]} for m in MODULES
        ],
        "cases": [case_payload(c) for c in all_cases()],
        "max_parallel": 2,
    }


@app.post("/api/rounds")
async def create_round(req: RoundRequest) -> dict:
    invalid = [m for m in req.modules if m not in MODULES]
    if invalid:
        raise HTTPException(status_code=400, detail=f"未知模块: {invalid}")
    try:
        rd = manager.start_round(req.modules, req.max_launches)
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return rd.to_dict()


@app.get("/api/rounds/{round_id}")
async def get_round(round_id: str) -> dict:
    rd = manager.get_round(round_id)
    if rd is None:
        raise HTTPException(status_code=404, detail="轮次不存在")
    return rd.to_dict()


@app.get("/api/rounds")
async def list_rounds() -> dict:
    current = manager.current.to_dict() if manager.current else None
    return {"current": current, "history": list(manager.history)}


PAGE_HTML = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>网关发布前模块测试台</title>
<style>
  :root { --bd:#d0d7de; --bg:#f6f8fa; --ok:#1a7f37; --bad:#cf222e; --warn:#9a6700; }
  * { box-sizing: border-box; }
  body { font-family: -apple-system, "Segoe UI", "PingFang SC", "Microsoft YaHei", sans-serif; margin:0; padding:24px; color:#1f2328; }
  h1 { font-size:20px; margin:0 0 4px; }
  .sub { color:#656d76; font-size:13px; margin-bottom:20px; }
  .card { border:1px solid var(--bd); border-radius:8px; padding:16px; margin-bottom:16px; background:#fff; }
  .mods label { display:inline-block; margin-right:18px; padding:8px 14px; border:1px solid var(--bd); border-radius:6px; cursor:pointer; background:var(--bg); }
  .mods input { margin-right:6px; }
  input[type=number] { width:90px; padding:6px; border:1px solid var(--bd); border-radius:6px; }
  button { padding:8px 20px; border:0; border-radius:6px; background:#0969da; color:#fff; font-size:14px; cursor:pointer; }
  button:disabled { background:#8c959f; cursor:not-allowed; }
  .stat { display:flex; gap:24px; flex-wrap:wrap; font-size:14px; }
  .stat b { font-size:18px; }
  .badge { display:inline-block; padding:2px 10px; border-radius:12px; font-size:13px; font-weight:600; }
  .running { background:#ddf4ff; color:#0969da; }
  .passed { background:#dafbe1; color:var(--ok); }
  .failed { background:#ffebe9; color:var(--bad); }
  table { width:100%; border-collapse:collapse; font-size:13px; }
  th, td { border:1px solid var(--bd); padding:6px 8px; text-align:left; vertical-align:top; }
  th { background:var(--bg); }
  .mono { font-family:ui-monospace, Menlo, Consolas, monospace; font-size:12px; white-space:pre-wrap; word-break:break-all; max-width:480px; }
  .st-passed { color:var(--ok); font-weight:600; }
  .st-failed { color:var(--bad); font-weight:600; }
  .st-timeout { color:var(--warn); font-weight:600; }
  #events { max-height:260px; overflow:auto; background:#0d1117; color:#c9d1d9; padding:10px; border-radius:6px; font-family:ui-monospace, Menlo, Consolas, monospace; font-size:12px; }
  .ev-timeout { color:#ffa657; } .ev-assertion, .ev-error, .ev-infeasible, .ev-budget { color:#ff7b72; }
  .ev-gate, .ev-covered { color:#7ee787; } .ev-dispatch, .ev-plan { color:#79c0ff; }
  .reason { padding:10px 12px; border-radius:6px; font-size:14px; }
  .reason.passed { background:#dafbe1; } .reason.failed { background:#ffebe9; }
  .chip { display:inline-block; padding:1px 8px; border-radius:10px; background:var(--bg); border:1px solid var(--bd); margin:2px; font-size:12px; }
</style>
</head>
<body>
<h1>网关发布前模块测试台</h1>
<div class="sub">勾选受影响模块 → 设定本轮命令启动次数上限 → 实跑内置用例（并行上限 2，超时终止整组进程，超时不计覆盖并自动补测）</div>

<div class="card">
  <div style="margin-bottom:12px"><b>1. 选择本轮受影响模块</b></div>
  <div class="mods" id="mods"></div>
  <div style="margin:14px 0 6px"><b>2. 本轮命令启动次数上限</b></div>
  <input type="number" id="maxLaunches" value="6" min="1" max="20">
  <div style="margin-top:14px"><button id="runBtn" onclick="startRound()">实跑一轮</button></div>
</div>

<div class="card" id="resultCard" style="display:none">
  <div class="stat">
    <div>轮次状态：<span id="rStatus"></span></div>
    <div>实际启动次数：<b id="rStarted"></b> / <span id="rMax"></span></div>
    <div>总用时：<b id="rElapsed"></b> s</div>
    <div>在途命令：<b id="rInFlight"></b></div>
  </div>
  <div style="margin-top:10px">
    已覆盖模块：<span id="rCovered"></span><br>
    缺测模块：<span id="rMissing"></span>
  </div>
  <div id="rReason" style="margin-top:10px"></div>
</div>

<div class="card" id="tableCard" style="display:none">
  <b>用例执行结果</b>
  <table style="margin-top:8px">
    <thead><tr><th>用例</th><th>覆盖模块</th><th>时限</th><th>耗时</th><th>退出码</th><th>状态</th><th>输出 / 错误</th></tr></thead>
    <tbody id="rows"></tbody>
  </table>
</div>

<div class="card" id="eventCard" style="display:none">
  <b>调度事件</b>
  <div id="events" style="margin-top:8px"></div>
</div>

<script>
let pollTimer = null, currentId = null, caseMap = {};

async function loadMeta() {
  const meta = await (await fetch('/api/meta')).json();
  caseMap = Object.fromEntries(meta.cases.map(c => [c.id, c]));
  document.getElementById('mods').innerHTML = meta.modules.map(m =>
    `<label><input type="checkbox" value="${m.id}"> ${m.label}（${m.id}）</label>`).join('');
}

async function startRound() {
  const modules = [...document.querySelectorAll('#mods input:checked')].map(e => e.value);
  const max_launches = parseInt(document.getElementById('maxLaunches').value, 10);
  if (!modules.length) { alert('请至少勾选一个模块'); return; }
  if (!Number.isInteger(max_launches) || max_launches < 1) { alert('启动次数上限须为正整数'); return; }
  document.getElementById('runBtn').disabled = true;
  try {
    const resp = await fetch('/api/rounds', {
      method:'POST', headers:{'Content-Type':'application/json'},
      body: JSON.stringify({modules, max_launches})
    });
    const data = await resp.json();
    if (!resp.ok) { alert(data.detail || '启动失败'); document.getElementById('runBtn').disabled = false; return; }
    currentId = data.id;
    ['resultCard','tableCard','eventCard'].forEach(id => document.getElementById(id).style.display='block');
    if (pollTimer) clearInterval(pollTimer);
    pollTimer = setInterval(poll, 500);
    poll();
  } catch (e) { alert('请求失败: ' + e); document.getElementById('runBtn').disabled = false; }
}

async function poll() {
  if (!currentId) return;
  const resp = await fetch(`/api/rounds/${currentId}`);
  const d = await resp.json();
  render(d);
  if (d.settled) {
    clearInterval(pollTimer); pollTimer = null;
    document.getElementById('runBtn').disabled = false;
  }
}

function esc(s){ return String(s ?? '').replace(/[&<>]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;'}[c])); }

function render(d) {
  document.getElementById('rStatus').innerHTML = `<span class="badge ${d.status}">${ {running:'进行中',passed:'放行',failed:'不予放行'}[d.status] }</span>`;
  document.getElementById('rStarted').textContent = d.started_count;
  document.getElementById('rMax').textContent = d.max_launches;
  document.getElementById('rElapsed').textContent = d.elapsed_seconds;
  document.getElementById('rInFlight').textContent = d.in_flight;
  document.getElementById('rCovered').innerHTML = d.covered_modules.map(m=>`<span class="chip">${esc(m)}</span>`).join('') || '—';
  document.getElementById('rMissing').innerHTML = d.missing_modules.map(m=>`<span class="chip" style="border-color:#cf222e;color:#cf222e">${esc(m)}</span>`).join('') || '无';
  const reasonEl = document.getElementById('rReason');
  reasonEl.className = 'reason ' + d.status;
  reasonEl.textContent = d.reason || '';

  document.getElementById('rows').innerHTML = d.results.map(r => {
    const c = caseMap[r.case_id] || {modules: [], timeout: '—'};
    return `
    <tr>
      <td>${esc(r.case_id)}</td>
      <td>${c.modules.map(m=>`<span class="chip">${esc(m)}</span>`).join('')}</td>
      <td>${c.timeout}s</td>
      <td>${r.duration}s</td>
      <td>${r.exit_code ?? '—'}</td>
      <td class="st-${r.status}">${ {passed:'通过',failed:'断言失败',timeout:'超时被杀'}[r.status] }${r.timed_out && r.killed_pids.length ? '<br>回收进程: ' + esc(r.killed_pids.join(',')) : ''}</td>
      <td class="mono">${esc(r.stdout)}${r.stderr ? '\\n[stderr]\\n' + esc(r.stderr) : ''}</td>
    </tr>`;}).join('');

  document.getElementById('events').innerHTML = d.events.map(e =>
    `<div class="ev-${esc(e.kind)}">[${e.at}s] ${esc(e.kind.toUpperCase())} ${esc(e.message)}</div>`).join('');
  document.getElementById('events').scrollTop = document.getElementById('events').scrollHeight;
}
loadMeta();
</script>
</body>
</html>
"""
