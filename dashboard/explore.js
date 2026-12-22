"use strict";

(() => {
  const views = {
    "#tra-cuu": { endpoint: "ledger", title: "Giao dịch", submit: "Tra cứu" },
    "#rui-ro": { endpoint: "alerts", title: "Cảnh báo rủi ro", submit: "Cập nhật" },
    "#overview": { endpoint: "intake", title: "Nhịp tiếp nhận", submit: "Cập nhật" },
  };
  const dateInput = byId("explorer-date");
  const transactionInput = byId("explorer-transaction");
  const statusInput = byId("explorer-status");
  const hourInput = byId("explorer-hour");
  const queueFilter = byId("queue-verification");
  const intakeMode = byId("intake-mode");
  const pagers = {
    ledger: {previous: byId("explorer-prev"), next: byId("explorer-next"), label: "explorer-page", rows: "explorer-rows"},
    alerts: {previous: byId("queue-prev"), next: byId("queue-next"), label: "queue-page", rows: "queue-rows"},
  };
  const selectedDates = new Map();
  const initial = new URLSearchParams(location.search);
  if (initial.get("date")) selectedDates.set(views[location.hash]?.endpoint ?? "ledger", initial.get("date"));
  hourInput.append(...Array.from({length: 24}, (_, hour) => {
    const option = element("option", String(hour).padStart(2, "0") + ":00");
    option.value = hour;
    return option;
  }));
  hourInput.value = initial.get("hour") ?? "";
  transactionInput.value = initial.get("transaction_id") ?? "";
  let view;
  let intakeVisited = false;
  let request;
  let data;
  let pageHistory = [];
  let before = null;
  let ledgerSource = initial.get("source") === "intake" ? "intake" : "";
  let ledgerFilters = {transaction_id: transactionInput.value, status: "", hour: hourInput.value};

  function dateLabel(iso) {
    return iso.split("-").reverse().join("/");
  }

  function showError(message) {
    text("explorer-error", message);
    byId("explorer-error").hidden = !message;
  }

  function stats(target, metrics) {
    byId(target).replaceChildren(...metrics.map(([label, value]) => {
      const tile = element("article", null, "metric");
      tile.append(element("span", label), element("strong", value));
      return tile;
    }));
  }

  function renderPage(result) {
    const pager = pagers[view];
    renderTransactionRows(byId(pager.rows), result.rows, result.labels_enabled);
    text(pager.label, `Trang ${pageHistory.length + 1}`);
    pager.previous.disabled = pageHistory.length === 0;
    pager.next.disabled = result.next_before == null;
  }

  function renderAlertsPage(result) {
    const {alerts, pending, fraud, legitimate, unavailable} = result.counts;
    const totalScored = result.distribution.counts.scored;
    const verified = result.distribution.counts.verified;
    stats("queue-metrics", [
      ["Cảnh báo trong ngày", number.format(alerts)],
      ["Tỷ lệ cảnh báo", totalScored ? percent.format(alerts / totalScored) : "—"],
      ["Độ phủ nhãn", totalScored ? percent.format(verified / totalScored) : "—"],
      ["Đã xác minh gian lận trong cảnh báo", verified ? number.format(fraud) : "Chưa có nhãn"],
    ]);
    text("queue-summary", `${number.format(result.filtered)} cảnh báo theo bộ lọc · Điểm rủi ro cao nhất trước`);
    renderPage(result);

    text("risk-threshold-note", `Ngưỡng hiện hành ${score.format(result.threshold)} · Các cột có độ rộng khoảng điểm khác nhau.`);
    const binNumber = new Intl.NumberFormat("vi-VN", {maximumFractionDigits: 8});
    renderHistogram("risk-chart", result.distribution.bins.map((bin, index, bins) => {
      const low = binNumber.format(bin.low);
      const high = binNumber.format(bin.high);
      const threshold = bin.low === result.threshold || (bin.high === 1 && result.threshold === 1);
      return {label: low, fullLabel: `${low} đến ${high}${index < bins.length - 1 ? " (cận trên không tính)" : ""}`,
        note: threshold ? `Mốc ngưỡng hiện hành ${score.format(result.threshold)}` : "",
        threshold: bin.high === 1 && result.threshold === 1 ? "end" : threshold ? "start" : null,
        values: [bin.scored - bin.alerted, bin.alerted]};
    }), [["Chưa phát cảnh báo", "plot-teal"], ["Đã phát cảnh báo", "plot-red"]], "Khoảng điểm");
    text("risk-review-summary", result.labels_enabled ? "Áp dụng cho các giao dịch đã có kết quả xác minh." : "Chưa có nhãn cho kỳ đang xem.");
    renderValues("risk-review", [
      ["Cảnh báo đã có nhãn", number.format(fraud + legitimate)],
      ["Xác minh gian lận", verified ? number.format(fraud) : "Chưa có nhãn"],
      ["Xác minh hợp lệ", verified ? number.format(legitimate) : "Chưa có nhãn"],
      [result.labels_enabled ? "Chờ xác minh" : "Cảnh báo chưa có nguồn nhãn", number.format(result.labels_enabled ? pending : unavailable)],
    ]);
  }

  function render(result) {
    dateInput.min = result.first_date ?? "";
    dateInput.max = result.last_date ?? "";
    if (!selectedDates.has(view) && (view === "alerts" || view === "intake" && intakeMode.value === "day")) {
      dateInput.value = result.date ?? "";
    }
    const range = result.first_date && result.last_date
      ? `Dữ liệu từ ${dateLabel(result.first_date)} đến ${dateLabel(result.last_date)}` : "";
    const selected = result.date ? `Đang xem ${dateLabel(result.date)}` : view === "ledger" && range ? "Toàn khoảng dữ liệu" : "";
    text("explorer-range", [selected, range].filter(Boolean).join(" · "));
    if (view === "ledger") {
      renderPage(result);
      const hour = ledgerFilters.hour ? `${ledgerFilters.hour.padStart(2, "0")}:00 UTC · ` : "";
      const summary = result.rows.length
        ? `${number.format(result.rows.length)} dòng trong trang` : "Không tìm thấy giao dịch theo bộ lọc.";
      text("explorer-ledger-summary", hour + summary);
    } else if (view === "alerts") {
      renderAlertsPage(result);
    } else {
      renderIntake(result, intakeMode.value === "day");
    }
  }

  async function load() {
    request?.abort();
    if (!view) return;
    const controller = new AbortController();
    request = controller;
    const query = new URLSearchParams({view});
    const date = selectedDates.get(view);
    if (date && (view !== "intake" || intakeMode.value === "day")) query.set("date", date);
    if (view === "ledger") {
      query.set("scope", "all");
      if (ledgerSource) query.set("source", ledgerSource);
      for (const [name, value] of Object.entries(ledgerFilters)) if (value) query.set(name, value);
    } else if (view === "alerts" && queueFilter.value) {
      query.set("review", queueFilter.value);
    } else if (view === "intake" && intakeMode.value === "day") {
      query.set("scope", "day");
    }
    if (view === "ledger") {
      if (ledgerFilters.status === "awaiting_source") {
        for (const name of ["source", "date", "hour", "transaction_id"]) query.delete(name);
      }
      byId("export-ledger").href = "/api/live/transactions.csv?" + query;
    }
    const pager = pagers[view];
    if (pager && before != null) query.set("before", before);
    showError("");
    byId("explorer").setAttribute("aria-busy", "true");
    byId("explorer-submit").disabled = true;
    if (pager) pager.previous.disabled = pager.next.disabled = true;
    try {
      const response = await fetch("/api/live/explore?" + query, {signal: AbortSignal.any([controller.signal, AbortSignal.timeout(5000)])});
      const result = await response.json();
      if (!response.ok) throw new Error(result.error ?? "Không đọc được dữ liệu.");
      if (request === controller) {
        data = result;
        render(result);
      }
    } catch (error) {
      if (request === controller && !controller.signal.aborted) {
        showError(error instanceof TypeError ? "Mất kết nối với hệ thống. Thử cập nhật lại." : error.message);
      }
    } finally {
      if (request === controller) {
        request = null;
        byId("explorer").setAttribute("aria-busy", "false");
        byId("explorer-submit").disabled = false;
      }
    }
  }

  function resetPage() {
    pageHistory = [];
    before = null;
  }

  function updateLedgerFilters() {
    ledgerFilters = {transaction_id: transactionInput.value.trim().replace(/^#/, ""),
      status: statusInput.value, hour: hourInput.value};
  }

  function route() {
    const current = views[location.hash];
    view = current?.endpoint;
    byId("explorer").hidden = !view;
    if (!view) {
      request?.abort();
      return;
    }
    resetPage();
    data = null;
    if (!selectedDates.has(view) && initial.get("date")) selectedDates.set(view, initial.get("date"));
    if (view === "intake" && !intakeVisited) {
      if (selectedDates.get(view)) intakeMode.value = "day";
      intakeVisited = true;
    }
    dateInput.value = selectedDates.get(view) ?? "";
    text("explorer-title", current.title);
    text("explorer-submit", current.submit);
    byId("explorer-search").hidden = view !== "ledger";
    byId("queue-filter").hidden = view !== "alerts";
    byId("intake-mode-field").hidden = view !== "intake";
    byId("explorer-date-field").hidden = view === "intake" && intakeMode.value === "recent";
    for (const hash of Object.keys(views)) byId(hash.slice(1)).hidden = hash !== location.hash;
    load();
  }

  byId("explorer-form").addEventListener("submit", (event) => {
    event.preventDefault();
    if (view === "ledger") updateLedgerFilters();
    resetPage();
    load();
  });
  dateInput.addEventListener("change", () => {
    if (dateInput.value) selectedDates.set(view, dateInput.value);
    else selectedDates.delete(view);
    if (view === "ledger") updateLedgerFilters();
    resetPage();
    load();
  });
  for (const input of [hourInput, statusInput]) {
    input.addEventListener("change", () => {
      updateLedgerFilters();
      resetPage();
      load();
    });
  }
  for (const input of [queueFilter, intakeMode]) {
    input.addEventListener("change", () => {
      byId("explorer-date-field").hidden = view === "intake" && intakeMode.value === "recent";
      resetPage();
      load();
    });
  }
  for (const {previous, next, rows} of Object.values(pagers)) {
    previous.addEventListener("click", () => {
      before = pageHistory.pop();
      load();
    });
    next.addEventListener("click", () => {
      if (data?.next_before == null) return;
      if (data.date) selectedDates.set(view, data.date);
      pageHistory.push(before);
      before = data.next_before;
      load();
    });
    byId(rows).addEventListener("click", (event) => {
      const button = event.target.closest("button[data-offset]");
      const row = data?.rows?.find((value) => value.offset === Number(button?.dataset.offset));
      if (row) openDetail(row.offset, row);
    });
  }
  setInterval(() => {
    if (!view || document.hidden || request || pageHistory.length
        || byId("explorer").contains(document.activeElement)
        || (selectedDates.has(view) && selectedDates.get(view) < data?.last_date)
        || (view === "ledger" && ledgerFilters.transaction_id)) return;
    if (["streaming", "draining"].includes(state.snapshot?.phase)) load();
  }, 5000);
  window.addEventListener("hashchange", route);
  route();
})();
