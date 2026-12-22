"use strict";

const el = (id) => document.getElementById(id);
const pageSize = 8;
const scoreNumber = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 5 });
const integers = new Intl.NumberFormat("vi-VN");
const statuses = {
  SCORED: { label: "Đã chấm điểm", css: "scored", color: "#65dfba" },
  DEFER: { label: "Hoãn xử lý", css: "defer", color: "#f5c37c" },
  DIAGNOSTIC: { label: "Diagnostics", css: "diagnostic", color: "#b3a3ff" },
};
const reasonNames = {
  SHADOW_SCORE_ONLY: "Chấm điểm shadow",
  DUPLICATE: "Bản tin trùng",
  FINGERPRINT_CONFLICT: "Xung đột nội dung",
  DEFER_TOO_LATE: "Đến sau watermark",
  SCORER_TIMEOUT: "Scorer quá thời hạn",
  SCORER_UNAVAILABLE: "Scorer gián đoạn",
  SCORER_INVALID_RESPONSE: "Kết quả đánh giá sai định dạng",
  INVALID_TRANSACTION_IDENTITY: "Định danh không hợp lệ",
  FEATURE_DTYPE: "Sai kiểu đặc trưng",
};

const state = { runs: [], current: null, page: 0, sort: "score", direction: -1 };
const fmt = (value) => value == null ? "—" : scoreNumber.format(value);
const briefReasons = (row) => row.reasons.map((reason) => reasonNames[reason] || reason).join(", ") || "—";

function normalizeRecord(record) {
  const data = record?.payload;
  const type = data?.schema_version;
  if (type !== "p3.decision.v1" && type !== "p3.diagnostic.v1") {
    throw new Error("Bản tin cần đúng cấu trúc kết quả hoặc ngoại lệ đã công bố.");
  }
  const status = type === "p3.diagnostic.v1" ? "DIAGNOSTIC" : data.decision_status;
  if (!Object.hasOwn(statuses, status) || (type === "p3.decision.v1" && status === "DIAGNOSTIC")) {
    throw new Error("Gặp trạng thái không được dashboard hỗ trợ.");
  }
  if (typeof data.run_id !== "string" || !data.run_id.trim()) {
    throw new Error("Bản tin thiếu run_id.");
  }
  const score = data.score ?? null;
  if ((status === "SCORED" && (!Number.isFinite(score) || score < 0 || score > 1))
      || (status !== "SCORED" && score !== null)) {
    throw new Error("Điểm rủi ro không khớp trạng thái hoặc nằm ngoài khoảng từ 0 đến 1.");
  }
  const source = data.source || {};
  const reasons = type === "p3.diagnostic.v1" ? [data.reason_code] : data.reason_codes;
  const start = data.received_at_ms;
  const end = data.decided_at_ms;
  const latency = Number.isFinite(start) && Number.isFinite(end) && end >= start ? end - start : null;
  return {
    runId: data.run_id, status, score, latency,
    event: typeof data.event_id === "string" ? data.event_id : data.occurrence_id || record.key || "—",
    id: data.transaction_id ?? (typeof data.event_id === "string" ? data.event_id.split(":").at(-1) : null),
    partition: Number.isSafeInteger(source.partition) ? source.partition : null,
    offset: Number.isSafeInteger(source.offset) ? source.offset : null,
    sourceTopic: typeof source.topic === "string" ? source.topic : null,
    model: typeof data.model_version === "string" ? data.model_version : null,
    action: typeof data.action === "string" ? data.action : null,
    attempts: Number.isSafeInteger(data.attempts) ? data.attempts : null,
    reasons: Array.isArray(reasons) ? reasons.filter((item) => typeof item === "string") : [],
  };
}

function makeRun({ label, outcomes, report = null, resources = [], path = null }) {
  const rows = outcomes.map(normalizeRecord);
  const runIds = new Set(rows.map((row) => row.runId));
  if (runIds.size !== 1) throw new Error("Chọn file kết quả của một lần chạy cho mỗi lần nhập.");
  const id = rows[0].runId;
  return { label: label || id, id, rows, report, resources, path };
}

function selectRun(run) {
  state.current = run;
  state.page = 0;
  state.sort = "score";
  state.direction = -1;
  el("query").value = "";
  el("status-filter").value = "";
  const actions = [...new Set(run.rows.map((row) => row.action).filter((action) => action && action !== "DEFER"))];
  el("mode").textContent = actions.length === 1 ? actions[0] : "REPLAY";
  el("run-key").textContent = run.id;
  const models = [...new Set(run.rows.map((row) => row.model).filter(Boolean))];
  el("model-key").textContent = models.length === 1 ? models[0] : models.length > 1 ? "Nhiều phiên bản mô hình" : "Chưa có phiên bản mô hình";
  renderSummary(run);
  renderTable();
  renderResources(run);
  renderSources(run);
}

function setNotice(message, error = false) {
  const element = el("notice");
  element.textContent = message;
  element.hidden = !message;
  element.classList.toggle("error", error);
}

function renderSummary(run) {
  const counts = { SCORED: 0, DEFER: 0, DIAGNOSTIC: 0 };
  run.rows.forEach((row) => counts[row.status]++);
  const total = run.receivedCount ?? run.rows.length;
  const scored = run.rows.filter((row) => row.status === "SCORED");
  const latency = scored.map((row) => row.latency).filter(Number.isFinite).sort((a, b) => a - b);
  const p95 = latency.length ? latency[Math.ceil(latency.length * .95) - 1] : null;
  el("total").textContent = integers.format(total);
  el("total-note").textContent = run.report?.replay === "fixture" ? "Fixture kiểm tra hợp đồng" : "Bản tin trong file kết quả";
  el("scored").textContent = integers.format(counts.SCORED);
  el("scored-note").textContent = total ? `${fmt(counts.SCORED * 100 / total)}% bản tin đầu vào` : "Chưa nhận giao dịch";
  el("deferred").textContent = integers.format(counts.DEFER);
  el("latency").textContent = p95 == null ? "—" : `${fmt(p95)} ms`;
  el("latency-note").textContent = latency.length ? `${integers.format(latency.length)} mẫu · trong bộ xử lý` : "Không có mẫu thời gian chấm";
  const entries = Object.entries(counts);
  const segments = [];
  for (const [status, count] of entries) {
    el("status-" + status.toLowerCase()).textContent = integers.format(count);
    if (count) {
      const segment = document.createElement("span");
      segment.style.width = `${count * 100 / Math.max(total, 1)}%`;
      segment.style.background = statuses[status].color;
      segments.push(segment);
    }
  }
  el("outcome-bar").replaceChildren(...segments);
  const audit = el("audit");
  const delta = run.report?.max_score_abs_error;
  const hasAudit = Number.isFinite(delta) && run.report.input_records === total
    && run.report.distinct_scored_events === counts.SCORED;
  audit.classList.toggle("verified", hasAudit && delta === 0);
  audit.textContent = hasAudit
    ? `Báo cáo batch · Sai lệch tối đa ${delta === 0 ? "0" : delta.toExponential(2)}`
    : "Đối chiếu batch cần report.json của lần chạy.";
  renderChart(scored.map((row) => row.score));
}

function histogram(scores, bins) {
  const max = scores.reduce((highest, value) => Math.max(highest, value), 0);
  const scales = [.001, .002, .005, .01, .02, .04, .08, .1, .2, .4, .6, .8, 1];
  const end = scales.find((limit) => max <= limit) ?? 1;
  const buckets = Array(bins).fill(0);
  for (const value of scores) buckets[Math.min(Math.floor(value / end * bins), bins - 1)]++;
  return { end, buckets };
}

function renderChart(scores) {
  const canvas = el("histogram");
  const width = canvas.clientWidth;
  const height = canvas.clientHeight;
  if (!width || !height) return;
  const ratio = Math.min(window.devicePixelRatio || 1, 2);
  canvas.width = Math.round(width * ratio);
  canvas.height = Math.round(height * ratio);
  const ctx = canvas.getContext("2d");
  ctx.scale(ratio, ratio);
  el("max-score").textContent = scores.length ? fmt(scores.reduce((max, score) => Math.max(max, score), 0)) : "—";
  el("score-domain").textContent = "";
  ctx.font = "12px system-ui, sans-serif";
  ctx.fillStyle = "#9eb0c3";
  if (!scores.length) {
    ctx.textAlign = "center";
    ctx.fillText("Chưa có giao dịch được chấm điểm", width / 2, height / 2);
    canvas.setAttribute("aria-label", "Chưa có giao dịch được chấm điểm");
    return;
  }
  const bins = 8;
  const { end, buckets } = histogram(scores, bins);
  const step = Math.max(1, Math.ceil(Math.max(...buckets) / 4));
  const scale = step * 4;
  const left = 35;
  const right = width - 9;
  const top = 13;
  const bottom = height - 25;
  const dx = (right - left) / bins;
  ctx.textAlign = "right";
  ctx.textBaseline = "middle";
  for (let i = 0; i <= 4; i++) {
    const y = bottom - (bottom - top) * i / 4;
    ctx.strokeStyle = "#26394b";
    ctx.beginPath();
    ctx.moveTo(left, y);
    ctx.lineTo(right, y);
    ctx.stroke();
    ctx.fillText(integers.format(i * step), left - 8, y);
  }
  for (let i = 0; i < bins; i++) {
    const bar = (bottom - top) * buckets[i] / scale;
    const x = left + i * dx + dx * .16;
    if (bar) {
      const shade = ctx.createLinearGradient(0, bottom - bar, 0, bottom);
      shade.addColorStop(0, "#78e7c2");
      shade.addColorStop(1, "#318974");
      ctx.fillStyle = shade;
      ctx.beginPath();
      ctx.roundRect(x, bottom - bar, dx * .68, bar, [3, 3, 0, 0]);
      ctx.fill();
    }
  }
  ctx.fillStyle = "#aebfd2";
  ctx.textAlign = "center";
  ctx.textBaseline = "top";
  for (let i = 0; i <= 4; i++) {
    const x = left + (right - left) * i / 4;
    ctx.fillText(fmt(end * i / 4), Math.max(21, Math.min(width - 17, x)), bottom + 7);
  }
  el("score-domain").textContent = `Trục điểm từ 0 đến ${fmt(end)}`;
  const descriptions = buckets.map((count, index) => `${fmt(end * index / bins)} đến ${fmt(end * (index + 1) / bins)} có ${count} giao dịch`);
  canvas.setAttribute("aria-label", `Phân bố điểm rủi ro. ${descriptions.join(". ")}.`);
}

function filteredRows() {
  const query = el("query").value.trim().toLocaleLowerCase("vi");
  const status = el("status-filter").value;
  return state.current.rows.filter((row) => (!status || row.status === status) &&
    (!query || [row.event, row.id, briefReasons(row), ...row.reasons].some(
      (part) => part != null && String(part).toLocaleLowerCase("vi").includes(query))))
    .sort((a, b) => {
      const first = a[state.sort];
      const second = b[state.sort];
      if (first == null) return second == null ? 0 : 1;
      if (second == null) return -1;
      return (first - second) * state.direction || (a.offset ?? 0) - (b.offset ?? 0);
    });
}

function addCell(row, text, className) {
  const cell = row.insertCell();
  cell.textContent = text;
  if (className) cell.className = className;
  return cell;
}

function renderTable() {
  const filtered = filteredRows();
  const pages = Math.max(1, Math.ceil(filtered.length / pageSize));
  state.page = Math.min(state.page, pages - 1);
  const page = filtered.slice(state.page * pageSize, (state.page + 1) * pageSize);
  const body = el("rows");
  body.replaceChildren();
  if (!page.length) {
    const cell = addCell(body.insertRow(), "Không có bản tin khớp bộ lọc.", "empty");
    cell.colSpan = 6;
  }
  for (const row of page) {
    const line = body.insertRow();
    const key = line.insertCell();
    const button = document.createElement("button");
    button.className = "row-open mono";
    button.textContent = row.id == null ? row.event : String(row.id);
    button.addEventListener("click", () => showDetails(row));
    key.append(button);
    const label = document.createElement("span");
    label.className = "row-sub";
    label.textContent = row.status === "DIAGNOSTIC" ? "Chẩn đoán bản tin" : "IEEE-CIS";
    key.append(label);
    const badge = document.createElement("span");
    badge.className = `badge ${statuses[row.status].css}`;
    badge.textContent = statuses[row.status].label;
    line.insertCell().append(badge);
    addCell(line, fmt(row.score), "cell-score");
    addCell(line, fmt(row.offset), "mono");
    addCell(line, briefReasons(row));
    addCell(line, row.latency == null ? "—" : `${fmt(row.latency)} ms`, "number");
  }
  el("table-count").textContent = `${integers.format(filtered.length)} / ${integers.format(state.current.rows.length)} bản tin`;
  el("page-summary").textContent = filtered.length ? `Trang ${state.page + 1} / ${pages}` : "0 bản tin";
  el("previous").disabled = state.page === 0;
  el("next").disabled = state.page + 1 >= pages;
  el("export").disabled = !filtered.length;
  for (const sort of ["score", "offset"]) {
    el(sort + "-column").setAttribute("aria-sort", state.sort === sort
      ? (state.direction === 1 ? "ascending" : "descending") : "none");
  }
}

function description(term, value) {
  const group = document.createElement("div");
  const dt = document.createElement("dt");
  const dd = document.createElement("dd");
  dt.textContent = term;
  dd.textContent = value ?? "—";
  group.append(dt, dd);
  return group;
}

function showDetails(row) {
  el("detail-title").textContent = row.event;
  const values = [
    ["Trạng thái", statuses[row.status].label],
    ["Hành động", row.action],
    ["Điểm xếp hạng rủi ro", row.score == null ? null : String(row.score)],
    ["Lý do", row.reasons.join(", ") || null],
    ["Phiên bản mô hình", row.model],
    ["Topic nguồn", row.sourceTopic],
    ["Partition / offset", row.offset == null ? null : `${row.partition ?? "—"} / ${row.offset}`],
    ["Số lần yêu cầu đánh giá", row.attempts],
    ["Độ trễ xử lý", row.latency == null ? null : `${row.latency} ms`],
  ];
  el("detail-fields").replaceChildren(...values.map(([term, value]) => description(term, value)));
  el("detail").showModal();
}

function renderResources(run) {
  const usage = run.resources.filter((raw) => typeof raw?.Name === "string" && typeof raw.MemUsage === "string");
  el("resources").hidden = !usage.length;
  const serviceNames = { kafka: "Tầng đệm", flink: "Bộ xử lý", scorer: "Bộ đánh giá" };
  el("resource-list").replaceChildren(...usage.map((row) => {
    const service = row.Name.match(/-(kafka|flink|scorer)-\d+$/)?.[1];
    return description(serviceNames[service] || row.Name, row.MemUsage);
  }));
}

function renderSources(run) {
  el("source-links").replaceChildren();
  if (!run.path || location.protocol !== "file:") return;
  for (const [file, label] of [["outcomes.ndjson", "Dữ liệu nguồn"], ["report.json", "Báo cáo replay"]]) {
    const link = document.createElement("a");
    link.href = `${run.path}/${file}`;
    link.textContent = label;
    el("source-links").append(link);
  }
}

async function loadFiles(files) {
  let outcomes = null;
  let resources = [];
  let report = null;
  let recordsFile = null;
  if (files.reduce((sum, file) => sum + file.size, 0) > 24 * 1024 * 1024) {
    throw new Error("Tổng dung lượng nhập vượt 24 MiB. Chọn một lần chạy Lite nhỏ hơn.");
  }
  for (const file of files) {
    const text = await file.text();
    const data = file.name.toLowerCase().endsWith(".json") ? JSON.parse(text)
      : text.split(/\r?\n/).filter((line) => line.trim()).map((line) => JSON.parse(line));
    if (Array.isArray(data) && data.length && data.every((row) => row?.payload)) {
      if (outcomes) throw new Error("Chọn một file outcomes.ndjson cho mỗi lượt nhập.");
      outcomes = data;
      recordsFile = file;
    } else if (Array.isArray(data) && data.length && data.every((row) => typeof row?.MemUsage === "string")) {
      resources = data;
    } else if (data && typeof data === "object" && Number.isSafeInteger(data.input_records)) {
      report = data;
    } else {
      throw new Error(`Định dạng không nhận diện được trong ${file.name}.`);
    }
  }
  if (!outcomes) throw new Error("Hãy chọn outcomes.ndjson. Có thể chọn thêm report.json và resources.jsonl.");
  if (report?.capture_sha256 && window.crypto?.subtle) {
    const digest = await window.crypto.subtle.digest("SHA-256", await recordsFile.arrayBuffer());
    const hex = Array.from(new Uint8Array(digest), (byte) => byte.toString(16).padStart(2, "0")).join("");
    if (hex !== report.capture_sha256) throw new Error("report.json và outcomes.ndjson thuộc hai lần chạy khác nhau.");
  }
  return makeRun({ outcomes, report, resources });
}

function appendRun(run) {
  const option = document.createElement("option");
  option.value = String(state.runs.length);
  option.textContent = run.label;
  state.runs.push(run);
  el("run-select").append(option);
  el("run-select").value = option.value;
}

function exportCsv() {
  const fields = (value) => {
    const text = value == null ? "" : String(value);
    const safe = typeof value === "string" && /^[\s]*[=+@-]|^[\r\t]/.test(text) ? "'" + text : text;
    return '"' + safe.replaceAll('"', '""') + '"';
  };
  const lines = [["event_id", "status", "score", "action", "partition", "offset", "reason_codes", "flink_ms"],
    ...filteredRows().map((row) => [
      row.event, row.status, row.score, row.action, row.partition, row.offset, row.reasons.join("|"), row.latency,
    ])];
  const content = lines.map((line) => line.map(fields).join(",")).join("\r\n");
  const url = URL.createObjectURL(new Blob(["\ufeff", content], { type: "text/csv;charset=utf-8" }));
  const link = document.createElement("a");
  link.href = url;
  link.download = state.current.id.replace(/[^a-z0-9_-]+/gi, "-") + "-outcomes.csv";
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

for (const source of window.P3_RUNS) appendRun(makeRun(source));
el("live-link").hidden = location.pathname !== "/archive";
el("run-select").value = "0";
selectRun(state.runs[0]);

el("run-select").addEventListener("change", (event) => {
  setNotice("");
  selectRun(state.runs[Number(event.target.value)]);
});
el("import-files").addEventListener("change", async (event) => {
  const files = [...event.target.files];
  event.target.value = "";
  if (!files.length) return;
  el("import-files").disabled = true;
  try {
    setNotice("Đang đọc file trên máy…");
    const run = await loadFiles(files);
    appendRun(run);
    selectRun(run);
    setNotice(`Đã nhập ${integers.format(run.rows.length)} bản tin của ${run.id}.`);
  } catch (error) {
    setNotice(error instanceof SyntaxError ? "Không đọc được JSON. Kiểm tra lại định dạng file." : error.message, true);
  } finally {
    el("import-files").disabled = false;
  }
});
for (const [name, type] of [["query", "input"], ["status-filter", "change"]]) {
  el(name).addEventListener(type, () => { state.page = 0; renderTable(); });
}
for (const key of ["score", "offset"]) {
  el("sort-" + key).addEventListener("click", () => {
    state.direction = state.sort === key ? -state.direction : key === "score" ? -1 : 1;
    state.sort = key;
    state.page = 0;
    renderTable();
  });
}
el("previous").addEventListener("click", () => { state.page--; renderTable(); });
el("next").addEventListener("click", () => { state.page++; renderTable(); });
el("export").addEventListener("click", exportCsv);
new ResizeObserver(() => {
  if (state.current) renderChart(state.current.rows.filter((row) => row.status === "SCORED").map((row) => row.score));
}).observe(el("histogram").parentElement);
