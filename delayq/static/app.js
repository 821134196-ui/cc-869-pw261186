// 可持久化延迟任务中间件 · 前端逻辑（原生 JS，无依赖）
const $ = (sel) => document.querySelector(sel);
const api = async (path, body) => {
  const opt = body
    ? { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) }
    : {};
  const r = await fetch(path, opt);
  const data = await r.json().catch(() => ({}));
  if (!r.ok) {
    alert(`请求失败 [${r.status}]\n${data.error || ""}\n任务确切状态: ${data.task ? data.task.state : "—"}`);
    throw new Error(data.error);
  }
  return data;
};

const fmtTs = (ts) => {
  if (ts === null || ts === undefined) return "—";
  const d = new Date(ts * 1000);
  const p = (n) => String(n).padStart(2, "0");
  return `${p(d.getUTCDate())} ${p(d.getUTCHours())}:${p(d.getUTCMinutes())}:${p(d.getUTCSeconds())}`;
};
const EVT_CN = {
  SCHEDULE: "预约", RESCHEDULE: "改期", CANCEL: "取消", CANCEL_REJECTED: "取消被拒",
  DUE: "到期", STALE_INTERCEPTED: "旧计划拦截", CLAIM: "领取", START: "开始执行",
  START_REJECTED: "开始被拒", COMPLETE: "执行完成", LEASE_RECOVERED: "租约回收",
  WORKER_LOST: "worker失联", RESET: "重置", QUEUE_SWITCH: "队列切换",
};

let snap = null;

async function refresh() {
  snap = await api("/api/snapshot");
  render();
}

function render() {
  if (!snap) return;
  renderClock();
  renderTasks();
  renderMetrics();
  renderLanes();
  renderEvents();
  document.querySelectorAll('input[name="queue"]').forEach((el) => {
    el.checked = el.value === snap.queue_kind;
  });
}

function renderClock() {
  const c = snap.clock;
  $("#clock-now").textContent = fmtTs(c.now);
  const mode = $("#clock-mode");
  mode.textContent = c.running ? `运行 ×${c.speed}` : "暂停";
  mode.className = "badge" + (c.running ? " run" : "");
}

function renderTasks() {
  const tb = $("#task-table tbody");
  tb.innerHTML = "";
  for (const t of snap.tasks) {
    const tr = document.createElement("tr");
    const mutable = ["SCHEDULED", "READY", "CLAIMED"].includes(t.state);
    const executable = t.state === "CLAIMED";
    tr.innerHTML = `
      <td><code>${t.id}</code></td>
      <td class="wrap">${esc(JSON.stringify(t.payload))}</td>
      <td>${fmtTs(t.fire_at)}<br><small class="hint">v${t.version}</small></td>
      <td>${t.version}</td>
      <td><span class="state state-${t.state}">${t.state}</span></td>
      <td>${fmtTs(t.lease_until)}</td>
      <td class="wrap">${t.result ? esc(JSON.stringify(t.result)) : "—"}</td>
      <td class="controls">
        <button data-task="${t.id}" data-op="reschedule" ${mutatable ? "" : "disabled"}>改期+10s</button>
        <button data-task="${t.id}" data-op="cancel" ${mutatable ? "" : "disabled"}>取消</button>
        <button data-task="${t.id}" data-op="start" ${executable ? "" : "disabled"}>开始执行</button>
        <button data-task="${t.id}" data-op="complete" ${t.state === "EXECUTING" ? "" : "disabled"}>完成</button>
      </td>`;
    tb.appendChild(tr);
  }
}

function renderMetrics() {
  const m = snap.metrics;
  const q = m.queue;
  const items = [
    ["队列类型", q.name === "heap" ? "最小堆(惰性)" : "时间轮(索引)", ""],
    ["物理条目 / 有效条目", `${q.physical_size} / ${q.live_size}`, q.physical_size > q.live_size ? "bad" : "good"],
    ["历史物理峰值", q.max_physical, ""],
    ["成功到期交付", m.deliveries, "good"],
    ["旧计划被拦截", m.stale_intercepted, m.stale_intercepted ? "bad" : "good"],
    ["交付逆序(相邻)", m.delivery_inversions, m.delivery_inversions ? "bad" : "good"],
    ["即时摘除次数", q.eager_removes, ""],
    ["取消→清理平均延迟(s)", m.cancel_cleanup_delay_avg ?? "—", ""],
    ["取消→清理最大延迟(s)", m.cancel_cleanup_delay_max ?? "—", ""],
    ["任务状态分布", Object.entries(m.tasks_by_state).map(([k, v]) => `${k}:${v}`).join(" ") || "空", ""],
  ];
  $("#metrics").innerHTML = items.map(([k, v, cls]) =>
    `<div class="metric"><div class="k">${k}</div><div class="v ${cls}">${v}</div></div>`).join("");
}

function renderLanes() {
  const byTask = new Map();
  const sys = [];
  for (const e of snap.events) {
    if (e.task_id) {
      if (!byTask.has(e.task_id)) byTask.set(e.task_id, []);
      byTask.get(e.task_id).push(e);
    } else sys.push(e);
  }
  const wrap = $("#lanes");
  wrap.innerHTML = "";
  const drawLane = (head, events) => {
    const lane = document.createElement("div");
    lane.className = "lane";
    lane.innerHTML = `<div class="lane-head">${head}</div>
      <div class="lane-track">${events.map((e, i) =>
        `${i ? '<span class="arrow">→</span>' : ""}
         <span class="evt evt-${e.kind}" title="${esc(JSON.stringify(e.detail || {}))}">
           ${EVT_CN[e.kind] || e.kind}<small>${fmtTs(e.at)}</small></span>`).join("")}</div>`;
    wrap.appendChild(lane);
  };
  for (const [tid, events] of byTask) drawLane(`<code>${tid}</code>`, events);
  if (sys.length) drawLane("系统事件", sys);
}

function renderEvents() {
  const tb = $("#event-table tbody");
  tb.innerHTML = snap.events.map((e) => `
    <tr>
      <td>${e.id}</td><td>${fmtTs(e.at)}</td>
      <td>${e.task_id ? `<code>${e.task_id}</code>` : "—"}</td>
      <td><span class="evt evt-${e.kind}">${EVT_CN[e.kind] || e.kind}</span></td>
      <td class="wrap">${e.detail ? esc(JSON.stringify(e.detail)) : ""}</td>
    </tr>`).join("");
}

function esc(s) {
  return String(s).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
}

// ---------------- 全局按钮 ----------------
document.addEventListener("click", async (ev) => {
  const btn = ev.target.closest("button");
  if (!btn) return;
  const act = btn.dataset.act;
  const op = btn.dataset.op;
  try {
    if (op) {
      const tid = btn.dataset.task;
      if (op === "reschedule") await api(`/api/tasks/${tid}/reschedule`, { delay_seconds: 10 });
      if (op === "cancel") await api(`/api/tasks/${tid}/cancel`, {});
      if (op === "start") await api(`/api/tasks/${tid}/start`, {});
      if (op === "complete") await api(`/api/tasks/${tid}/complete`, { ok: true, result: { done: true } });
      return refresh();
    }
    switch (act) {
      case "clock-start": await api("/api/clock/start", { speed: 1 }); break;
      case "clock-pause": await api("/api/clock/pause", {}); break;
      case "clock-advance":
        await api("/api/clock/advance", { seconds: Number($("#step-sec").value || 1) }); break;
      case "clock-reset": await api("/api/clock/reset", {}); break;
      case "schedule":
        await api("/api/tasks", {
          payload: { name: $("#new-name").value || "任务" },
          delay_seconds: Number($("#new-delay").value || 10),
        }); break;
      case "claim": await api("/api/claim", {}); break;
      case "tick": await api("/api/tick", {}); break;
      case "switch-queue": {
        const kind = document.querySelector('input[name="queue"]:checked')?.value || "heap";
        await api("/api/queue", { kind }); break;
      }
      case "restart": await api("/api/restart", {}); break;
      case "reset": {
        const kind = document.querySelector('input[name="queue"]:checked')?.value || "heap";
        await api("/api/reset", { queue: kind }); break;
      }
      case "benchmark": return runBenchmark();
      default:
        if (act && act.startsWith("scn:")) return runScenario(act.slice(4));
    }
    refresh();
  } catch (_) { /* 错误已弹窗 */ }
});

// ---------------- 场景 ----------------
async function loadScenarios() {
  const { scenarios } = await api("/api/scenarios");
  const names = {
    cancel_race: "取消 vs 到期竞态",
    reschedule_race: "改期 vs 旧计划竞态",
    claim_cancel: "领取后取消",
    executing_exact_state: "执行中取消（确切状态）",
    cross_day: "跨日触发",
    restart_recovery: "重启 + 租约恢复",
  };
  $("#scenario-btns").innerHTML = scenarios.map((s) =>
    `<button data-act="scn:${s}">${names[s] || s}</button>`).join("");
}

async function runScenario(name) {
  const r = await api("/api/scenarios/run", { name });
  await refresh();
  const box = $("#scenario-narrative");
  box.classList.remove("hidden");
  box.innerHTML = `<strong>${r.title}</strong><ol>${r.narrative.map((n) => `<li>${esc(n)}</li>`).join("")}</ol>`;
  box.scrollIntoView({ behavior: "smooth", block: "nearest" });
}

// ---------------- 基准对比 ----------------
async function runBenchmark() {
  const r = await api("/api/benchmark");
  const col = (d, title, win) => `
    <div class="bench-col ${win ? "win" : ""}">
      <h3>${title} ${win ? "✓" : ""}</h3>
      ${Object.entries(d).filter(([k]) => k !== "kind").map(([k, v]) =>
        `<div class="metric"><div class="k">${k}</div><div class="v">${v}</div></div>`).join("")}
    </div>`;
  const verdictCn = {
    heap: "选择：最小堆", wheel: "选择：时间轮", tradeoff: "权衡：按业务侧重选择",
  };
  $("#benchmark").innerHTML = `
    <p class="hint">负载参数：${esc(JSON.stringify(r.params))}；
      两种结构有效交付集合一致：<b>${r.equivalence.same_delivery_set ? "是 ✓" : "否 ✗"}</b>
      （heap=${r.equivalence.heap_delivered}，wheel=${r.equivalence.wheel_delivered}）</p>
    <div class="bench-grid">
      ${col(r.heap, "最小堆 + 惰性删除", r.verdict === "heap")}
      ${col(r.wheel, "时间轮 + 索引即时摘除", r.verdict === "wheel")}
    </div>
    <div class="verdict">
      <strong>${verdictCn[r.verdict] || r.verdict}</strong>：${esc(r.reason)}<br>
      <span class="hint">${esc(r.selection_rule)}</span>
    </div>`;
}

loadScenarios();
refresh();
setInterval(refresh, 1500);
