"use strict";

const byId = (id) => document.getElementById(id);
const number = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 1 });
const money = new Intl.NumberFormat("vi-VN", {style: "currency", currency: "USD", currencyDisplay: "narrowSymbol",
  minimumFractionDigits: 2, maximumFractionDigits: 3});
const score = new Intl.NumberFormat("vi-VN", { minimumFractionDigits: 3, maximumFractionDigits: 8 });
const notificationScore = new Intl.NumberFormat("vi-VN", {maximumFractionDigits: 4});
const timestamp = new Intl.DateTimeFormat("vi-VN", {
  timeZone: "UTC", hourCycle: "h23", year: "numeric", month: "2-digit", day: "2-digit",
  hour: "2-digit", minute: "2-digit", second: "2-digit",
});
const percent = new Intl.NumberFormat("vi-VN", { style: "percent", maximumFractionDigits: 1 });
const phases = {
  idle: ["Chờ dữ liệu", "default", "Hệ thống sẵn sàng nhận giao dịch khi nguồn dữ liệu được mở."],
  interrupted: ["Nguồn đã dừng", "warn", "Các giao dịch đã vào tầng đệm tiếp tục được xử lý."],
  preparing: ["Đang chuẩn bị", "default", "Đang chuẩn bị nguồn giao dịch."],
  streaming: ["Đang tiếp nhận", "good", "Giao dịch đang được tiếp nhận theo nhịp ghi nhận của nguồn."],
  stored: ["Phiên đã lưu", "default", "Đang tra cứu dữ liệu của phiên đã lưu."],
  paused: ["Đã tạm dừng", "warn", "Nguồn đang tạm dừng. Các giao dịch đã tiếp nhận tiếp tục được xử lý."],
  draining: ["Đang đối soát", "warn", "Nguồn đã gửi hết dữ liệu. Hệ thống đang xử lý phần còn lại trong hàng chờ."],
  complete: ["Đã hoàn tất", "good", "Toàn bộ bản tin đã có kết quả xử lý hoặc được chuyển sang hàng kiểm tra."],
  error: ["Phiên gặp lỗi", "bad", "Xem trạng thái tiếp nhận và các ngoại lệ của phiên."],
};
const reasons = {
  DUPLICATE: "Giao dịch trùng",
  FINGERPRINT_CONFLICT: "Trùng mã với nội dung khác",
  CSV_MISSING_AMOUNT: "Thiếu giá trị giao dịch",
  CSV_ROW_SHAPE: "Sai cấu trúc bản ghi nguồn",
  CSV_TRANSACTION_ID: "Mã giao dịch không hợp lệ",
  CSV_TIMESTAMP: "Thời gian giao dịch không hợp lệ",
  CSV_OUT_OF_ORDER: "Thời gian giao dịch lùi so với bản ghi trước",
  CSV_IDENTITY_CONFLICT: "Thông tin định danh trùng hoặc sai cấu trúc",
  FEATURE_DTYPE: "Sai kiểu dữ liệu đặc trưng",
  FEATURE_CATEGORY_CODE: "Mã danh mục không hợp lệ",
  DEFER_TOO_LATE: "Giao dịch đến ngoài cửa sổ xử lý",
  SCORER_TIMEOUT: "Hết thời gian chờ đánh giá rủi ro",
  SHADOW_SCORE_ONLY: "Đã có điểm rủi ro",
};
const state = { snapshot: null, online: false, saving: false, thresholdDirty: false, alertId: null };
let toastTimer;
let toastOffset;
let toastAdditional = 0;

function element(tag, value, className) {
  const node = document.createElement(tag);
  if (value != null) node.textContent = value;
  if (className) node.className = className;
  return node;
}

function text(id, value) {
  const node = byId(id);
  const content = String(value);
  if (node.textContent !== content) node.textContent = content;
}

function format(formatter, value) {
  return Number.isFinite(value) ? formatter.format(value) : "—";
}

function transactionId(row) {
  const value = row.transaction_id ?? row.event_id?.split(":").at(-1);
  return value == null ? `Offset ${row.offset}` : "#" + value;
}

function decisionState(row) {
  if (row.status === "AWAITING_SOURCE") return ["Chờ ghép nguồn", "warn"];
  if (row.status === "DLQ") return ["Cần kiểm tra", "warn"];
  if (row.status === "SCORED") return row.stored ? ["Đã chấm điểm", "good"] : ["Đã chấm · chờ lưu", "warn"];
  return ["Chờ chấm điểm", "default"];
}

function controls() {
  const disabled = state.saving || !state.online || state.snapshot?.phase === "stored";
  byId("threshold").disabled = disabled;
  byId("save-threshold").disabled = disabled;
}

function renderSummary(snapshot) {
  const phase = phases[snapshot.phase];
  byId("phase").dataset.tone = phase[1];
  text("phase-label", phase[0]);
  const check = snapshot.reconciliation;
  byId("phase").title = check?.reason || phase[2];
  text("updated-through", snapshot.last_event_time_ms == null ? "" :
    `Giao dịch đến ${timestamp.format(snapshot.last_event_time_ms)} UTC`);
  const { input_seen, matched_scored, matched_stored } = snapshot.stats;
  text("stage-input", number.format(input_seen));
  text("stage-decision", number.format(matched_scored));
  text("stage-output", number.format(matched_stored));
  text("stage-output-label", snapshot.cassandra ? "Đã lưu vào kho" : "Đã đối soát");
  const warning = snapshot.error ? "Luồng tiếp nhận gặp sự cố. Kiểm tra nguồn dữ liệu trong Đối soát."
    : ["unverified", "mismatch", "conflict"].includes(check?.status) ? check.reason : "";
  text("stream-error", warning);
  byId("stream-error").hidden = !warning;
  if (!state.thresholdDirty && !state.saving) byId("threshold").value = snapshot.threshold;
  const thresholdUse = snapshot.phase === "stored" ? "Phiên tra cứu" : "Áp dụng cho kết quả mới";
  text("threshold-default", `Mặc định ${score.format(snapshot.default_threshold)} · ${thresholdUse}`);
}

function renderValues(id, pairs) {
  const list = byId(id);
  const key = JSON.stringify(pairs);
  if (list.dataset.values === key) return;
  list.dataset.values = key;
  list.replaceChildren(...pairs.map(([label, value, href]) => {
    const node = element("div");
    const description = element("dd", href ? null : value);
    if (href) {
      const link = element("a", null, "summary-alerts");
      link.href = href;
      link.setAttribute("aria-label", `${value} cảnh báo. Xem ngày có cảnh báo gần nhất trong kỳ.`);
      const mark = element("span", "!", "alert-mark");
      mark.setAttribute("aria-hidden", "true");
      link.append(mark, element("span", value));
      description.append(link);
    }
    node.append(element("dt", label), description);
    return node;
  }));
}

function verificationStatus(row, enabled) {
  if (row.status !== "SCORED") return "—";
  if (!enabled) return "Chưa có nhãn";
  if (row.verification_label === 1) return "Đã xác minh gian lận";
  if (row.verification_label === 0) return "Giao dịch hợp lệ";
  return row.verification_checked ? "Thiếu nguồn xác minh" : "Chờ xác minh";
}

function renderHistogram(target, bins, legend, unit, detailsLabel = "Xem số liệu") {
  const panel = byId(target);
  const key = JSON.stringify(bins);
  if (panel.dataset.key === key) return;
  panel.dataset.key = key;
  if (!bins.length || (!bins.some((bin) => bin.coverage) && !bins.some((bin) => bin.values.some(Boolean)))) {
    panel.replaceChildren(element("p", "Chưa có dữ liệu trong khoảng thời gian này.", "explorer-empty"));
    return;
  }
  const max = Math.max(1, ...bins.map((bin) => bin.values.reduce((sum, value) => sum + (value ?? 0), 0)));
  const magnitude = Math.max(1, 10 ** Math.floor(Math.log10(max / 4)));
  const step = magnitude * [1, 2, 5, 10].find((factor) => factor * magnitude >= max / 4);
  const steps = Math.ceil(max / step);
  const scaleMax = steps * step;
  const priorDetails = panel.querySelector("details");
  const priorScroll = panel.querySelector(".plot-scroll")?.scrollLeft ?? 0;
  const focused = priorDetails?.contains(document.activeElement) ? document.activeElement : null;
  const legendList = element("ul", null, "plot-legend");
  for (const [label, tone] of legend) {
    const item = element("li");
    item.append(element("i", null, `plot-fill ${tone}`), element("span", label));
    legendList.append(item);
  }
  legendList.hidden = legend.length === 1;
  const scroller = element("div", null, "plot-scroll");
  const plot = element("div", null, "plot");
  plot.style.setProperty("--plot-columns", bins.length);
  plot.style.setProperty("--plot-step-size", (100 / steps) + "%");
  const chart = element("div", null, "plot-bars");
  const labels = element("div", null, "plot-labels");
  chart.setAttribute("aria-hidden", "true");
  labels.setAttribute("aria-hidden", "true");
  for (const bin of bins) {
    const column = element(bin.href ? "a" : "div", null, "plot-column");
    if (bin.href) {
      column.href = bin.href;
      column.tabIndex = -1;
    }
    if (bin.threshold) column.dataset.threshold = bin.threshold;
    const counts = legend.map(([label], index) => `${label} ${format(number, bin.values[index])}`).join(" · ");
    column.title = [bin.fullLabel, bin.note, counts].filter(Boolean).join(" · ");
    if (bin.coverage) column.dataset.coverage = bin.coverage;
    bin.values.forEach((value, index) => {
      if (!value) return;
      const bar = element("i", null, `plot-fill ${legend[index][1]}`);
      bar.style.height = (value / scaleMax * 100) + "%";
      column.append(bar);
    });
    chart.append(column);
    labels.append(element("span", bin.label));
  }
  const axis = element("div", null, "plot-axis");
  axis.setAttribute("aria-hidden", "true");
  for (let tick = steps; tick >= 0; tick--) axis.append(element("span", number.format(tick * step)));
  plot.append(axis, chart, labels);
  scroller.append(plot);

  const details = element("details", null, "plot-data");
  details.open = priorDetails?.open ?? false;
  details.append(element("summary", detailsLabel));
  const tableScroll = element("div", null, "table-scroll");
  const table = element("table");
  const heading = element("tr");
  [unit, ...legend.map(([label]) => label)].forEach((label) => {
    const cell = element("th", label);
    cell.scope = "col";
    if (heading.children.length) cell.className = "num";
    heading.append(cell);
  });
  table.createTHead().append(heading);
  const body = table.createTBody();
  for (const bin of bins) {
    const row = body.insertRow();
    const label = element("th", bin.href ? null : bin.fullLabel);
    label.scope = "row";
    if (bin.href) {
      const link = element("a", bin.fullLabel);
      link.href = bin.href;
      label.append(link);
    }
    if (bin.note) label.append(element("small", bin.note, "plot-note"));
    row.append(label, ...bin.values.map((value) => element("td", format(number, value), "num")));
  }
  tableScroll.append(table);
  details.append(tableScroll);
  panel.replaceChildren(legendList, scroller, details);
  scroller.scrollLeft = priorScroll;
  if (focused) {
    const match = [...details.querySelectorAll("a")].find((link) => link.href === focused.href);
    (match ?? details.querySelector("summary")).focus({ preventScroll: true });
  }
}


function renderIntake(data, calendarDay = false) {
  if (!data?.hours.length) {
    text("intake-total", "—");
    text("intake-window", "");
    renderHistogram("chart", [], [["Giao dịch", "plot-teal"]], "Giờ UTC");
    return;
  }
  const bins = data.hours.map((record) => {
    const iso = new Date(record.start_ms).toISOString();
    const date = iso.slice(0, 10);
    const hour = iso.slice(11, 13);
    const shortDate = date.slice(8, 10) + "/" + date.slice(5, 7);
    const note = { unobserved: "Chưa quan sát", partial: "Một phần giờ" }[record.coverage];
    return {
      label: hour === "00" ? shortDate : Number(hour) % 3 === 0 ? hour : "",
      fullLabel: `${shortDate}/${date.slice(0, 4)} ${hour}:00`,
      coverage: record.coverage,
      href: record.count == null ? null : `/live?date=${date}&hour=${Number(hour)}&source=intake#tra-cuu`,
      note,
      values: [record.count],
    };
  });
  text("intake-total", number.format(data.total));
  const range = calendarDay ? `Ngày ${bins[0].fullLabel.split(" ")[0]} UTC`
    : `Cập nhật đến ${timestamp.format(data.through_ms)} UTC`;
  text("intake-window", range + (data.hours.some((hour) => hour.coverage === "partial")
    ? " · Giờ kẻ sọc được ghi nhận một phần." : ""));
  renderHistogram("chart", bins, [["Giao dịch", "plot-teal"]], "Giờ UTC", "Xem số liệu theo giờ");
}

function closeToast() {
  clearTimeout(toastTimer);
  byId("toast").hidden = true;
}

function scheduleToastClose() {
  clearTimeout(toastTimer);
  const toast = byId("toast");
  if (!toast.hidden && !toast.matches(":hover, :focus-within")) {
    toastTimer = setTimeout(closeToast, 8500);
  }
}

function showToast(alert, count) {
  const toast = byId("toast");
  if (toast.hidden) {
    toastOffset = alert.offset;
    toastAdditional = count - 1;
    const rounded = notificationScore.format(alert.score);
    const detail = `${transactionId(alert)} · Điểm rủi ro ${rounded}`;
    text("toast-text", detail);
    text("alert-announcement", `Cảnh báo giao dịch ${detail}`);
    toast.hidden = false;
    scheduleToastClose();
  } else {
    toastAdditional += count;
  }
  text("toast-more", toastAdditional ? `+${number.format(toastAdditional)} cảnh báo khác` : "");
  byId("toast-more").hidden = toastAdditional === 0;
}

function renderAlerts(snapshot) {
  const newest = snapshot.alerts[0];
  if (newest && state.alertId != null && newest.id > state.alertId) {
    showToast(newest, newest.id - state.alertId);
  }
  state.alertId = newest?.id ?? 0;
}

function renderTransactionRows(table, rows, verificationEnabled) {
  const fragment = document.createDocumentFragment();
  if (!rows.length) {
    const row = element("tr");
    const empty = element("td", "Chưa có bản tin phù hợp.", "empty");
    empty.colSpan = 7;
    row.append(empty);
    fragment.append(row);
  }
  for (const data of rows) {
    const row = element("tr");
    const link = element("button", transactionId(data), "transaction-link");
    link.type = "button";
    link.dataset.offset = data.offset;
    link.disabled = data.status === "AWAITING_SOURCE";
    const id = element("td");
    id.append(link);
    if (data.alert_threshold != null) {
      const mark = element("span", "!", "alert-mark inline-alert");
      mark.setAttribute("aria-label", "Cảnh báo nghi vấn gian lận");
      id.append(mark);
    }
    const [label, tone] = decisionState(data);
    const status = element("td");
    const badge = element("span", label, "status");
    badge.dataset.tone = tone;
    status.append(badge);
    row.append(id, element("td", format(timestamp, data.event_time_ms)),
      element("td", format(money, data.amount), "num"), status, element("td", format(score, data.score), "num"),
      element("td", Number.isFinite(data.duration_ms) ? number.format(data.duration_ms) + " ms" : "—", "num"),
      element("td", verificationStatus(data, verificationEnabled)));
    fragment.append(row);
  }
  table.replaceChildren(fragment);
}

async function openDetail(offset, selectedRow) {
  let row = selectedRow ?? state.snapshot?.transactions.find((item) => item.offset === offset);
  if (!row) {
    try {
      const response = await fetch(`/api/live?offset=${offset}`, { signal: AbortSignal.timeout(4000) });
      if (response.ok) row = (await response.json()).transactions[0];
    } catch {
      // The alert summary remains available while the observer reconnects.
    }
  }
  const alert = state.snapshot?.alerts.find((item) => item.offset === offset);
  const detail = row ?? alert;
  if (!detail) return;
  text("detail-title", `Giao dịch ${transactionId(detail)}`);
  const metadata = [
    ["Vị trí bản ghi nguồn", offset],
    ["Điểm xếp hạng rủi ro", format(score, detail.score)],
    ["Ngưỡng tại thời điểm cảnh báo", format(score, row?.alert_threshold ?? alert?.threshold)],
  ];
  if (row) {
    metadata.push(["Trạng thái", decisionState(row)[0]], ["Giờ giao dịch (UTC)", format(timestamp, row.event_time_ms)],
      ["Số tiền", format(money, row.amount)], ["Mã nhóm sản phẩm", row.product ?? "—"],
      ["Xác minh", verificationStatus(row, state.snapshot?.verification.enabled ?? Boolean(row.verification_label != null))],
      ["Lý do", reasons[row.reason] ?? row.reason ?? "—"]);
  }
  byId("detail-values").replaceChildren(...metadata.map(([label, value]) => {
    const pair = element("div");
    pair.append(element("dt", label), element("dd", value));
    return pair;
  }));
  text("detail-proof", row?.model_version ?? "—");
  const timeline = [
    ["Tầng đệm tiếp nhận", row?.kafka_ms == null ? "—" : format(timestamp, row.kafka_ms) + " UTC"],
    [row?.status === "DLQ" ? "Chuyển sang hàng kiểm tra" : "Bộ đánh giá rủi ro", row?.decision_ms == null ? "—" : format(timestamp, row.decision_ms) + " UTC"],
  ];
  if (row?.commit_seen_ms != null) {
    timeline.push(["Kết quả đã ghi", format(timestamp, row.commit_seen_ms) + " UTC"]);
  }
  if (state.snapshot?.cassandra && row?.status !== "DLQ") {
    timeline.push(["Kho giao dịch", row?.stored_ms == null ? "Chờ lưu" : format(timestamp, row.stored_ms) + " UTC"]);
  }
  if (row?.verification_dt != null) {
    timeline.push(["Nhãn có hiệu lực (giờ giao dịch)", format(timestamp, 1514764800000 + 1000 * row.verification_dt) + " UTC"]);
  }
  byId("detail-timeline").replaceChildren(...timeline.map(([label, value]) => {
    const item = element("li");
    item.append(element("strong", label), element("span", value, "timeline-time"));
    return item;
  }));
  const dialog = byId("detail");
  if (!dialog.open) dialog.showModal();
}

let requestVersion = 0;
async function poll() {
  const version = requestVersion;
  let delay = 600;
  try {
    const response = await fetch("/api/live?summary=1", {cache: "no-store", signal: AbortSignal.timeout(4000)});
    if (!response.ok) throw new Error("Không đọc được trạng thái phiên.");
    const snapshot = await response.json();
    if (version === requestVersion) {
      if (state.snapshot && state.snapshot.session_id !== snapshot.session_id) {
        state.alertId = null;
        state.thresholdDirty = false;
        closeToast();
      }
      state.snapshot = snapshot;
      state.online = true;
      renderSummary(snapshot);
      renderAlerts(snapshot);
      controls();
    }
    if (snapshot.phase === "stored") delay = 5000;
    else if (["complete", "idle", "error"].includes(snapshot.phase)) delay = 1300;
  } catch {
    if (version === requestVersion) {
      state.online = false;
      byId("phase").dataset.tone = "bad";
      text("phase-label", "Mất kết nối");
      byId("phase").title = "Đang kết nối lại với bộ theo dõi.";
      controls();
    }
    delay = 1600;
  }
  setTimeout(poll, delay);
}

byId("threshold").addEventListener("input", () => { state.thresholdDirty = true; });
byId("threshold-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  if (state.saving || !state.online) return;
  const input = byId("threshold");
  const message = byId("threshold-message");
  state.saving = true;
  requestVersion++;
  message.hidden = true;
  controls();
  try {
    const response = await fetch("/api/live/threshold", {
      method: "POST", headers: { "Content-Type": "application/json", "X-P3-Dashboard": "live" },
      body: JSON.stringify({ threshold: input.valueAsNumber }), signal: AbortSignal.timeout(5000),
    });
    const data = await response.json();
    if (!response.ok) throw new Error(data.error);
    input.value = data.threshold;
    text("threshold-message", "Đã áp dụng cho các kết quả mới.");
    state.thresholdDirty = false;
    delete message.dataset.error;
  } catch (error) {
    text("threshold-message", error.message || "Không cập nhật được ngưỡng.");
    message.dataset.error = "";
  } finally {
    message.hidden = false;
    state.saving = false;
    controls();
  }
});

byId("dismiss-alert").addEventListener("click", closeToast);
byId("view-alert").addEventListener("click", () => {
  closeToast();
  if (toastOffset != null) openDetail(toastOffset);
});
for (const event of ["pointerenter", "focusin"]) {
  byId("toast").addEventListener(event, () => clearTimeout(toastTimer));
}
for (const event of ["pointerleave", "focusout"]) {
  byId("toast").addEventListener(event, () => setTimeout(scheduleToastClose, 0));
}
poll();
