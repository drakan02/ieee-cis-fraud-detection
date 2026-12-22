"use strict";

(() => {
  const views = {
    executive: ["Tổng quan giao dịch", "Theo dõi giá trị, số giao dịch và cảnh báo trong từng tháng."],
    comparison: ["So sánh giao dịch", "Theo dõi giá trị và số lượng theo các kỳ."],
    portfolio: ["Cơ cấu giao dịch", "Nhận biết nhóm có giá trị lớn hoặc tỷ lệ cảnh báo cần xem xét."],
    operations: ["Sức khỏe hệ thống", "Xác định hàng chờ đang tăng ở đâu và chặng nào xử lý chậm."],
    audit: ["Đối soát giao dịch", "Kiểm tra đầu vào, kết quả, bản tin ngoại lệ và lịch sử đổi ngưỡng."],
    quality: ["Chất lượng dữ liệu", "Kiểm tra độ đầy đủ của giao dịch và phạm vi có thể xác minh."],
  };
  const business = byId("business");
  const form = byId("business-form");
  const from = byId("business-from");
  const to = byId("business-to");
  const monthSelect = byId("business-month");
  const comparisonGrain = byId("comparison-grain");
  const links = [...document.querySelectorAll("[data-business-view]")];
  const compact = new Intl.NumberFormat("vi-VN", { notation: "compact", compactDisplay: "long", maximumFractionDigits: 1 });
  const axisTime = new Intl.DateTimeFormat("vi-VN", { timeZone: "UTC", hour: "2-digit", minute: "2-digit", hourCycle: "h23" });
  const teal = "#08796b";
  const blue = "#315f9c";
  const amber = "#a06427";
  const historyColor = "#697586";
  const charts = new Map();
  const dollarsOnAxis = (value) => `${compact.format(value)} $`;
  const businessPercent = new Intl.NumberFormat("vi-VN", { style: "percent", maximumFractionDigits: 2 });
  const counts = (value) => format(number, value);
  const amounts = (value) => format(money, value);
  const rate = (numerator, denominator) => denominator ? businessPercent.format(numerator / denominator) : "—";
  const fullDate = (iso) => iso.split("-").reverse().join("/");
  const shortDate = (iso) => fullDate(iso).slice(0, 5);
  const testMonth = "2018-08";
  const excludedMonth = "2018-07";
  // UTC CSV totals and retrospective scores from blend-lgbm-xgb-history at the fixed release threshold.
  // [day, unique IDs, value × 1000, scored, alerts, labeled, confirmed fraud, detected fraud]
  const historyDays = {
    "2018-01": [
      [2,5122,742186931,5122,313,5122,112,108], [3,3730,453400013,3730,254,3730,123,120], [4,3241,348517434,3241,197,3241,92,91], [5,4036,515968997,4036,235,4036,115,112],
      [6,3964,543140641,3964,260,3964,127,123], [7,3717,476860620,3717,216,3717,99,98], [8,3786,534372081,3786,250,3786,136,134], [9,3999,546577819,3999,225,3999,93,89],
      [10,3907,456672979,3907,258,3907,119,116], [11,3445,355377377,3445,236,3445,90,89], [12,4319,579746525,4319,251,4319,123,116], [13,4164,518737722,4164,215,4164,84,79],
      [14,4183,559196186,4183,234,4183,82,79], [15,4446,605741654,4446,295,4446,126,122], [16,5034,697884615,5034,267,5034,143,139], [17,4325,503902994,4325,195,4325,70,68],
      [18,3805,402041040,3805,229,3805,126,119], [19,5585,749349635,5585,272,5585,161,158], [20,5526,775397377,5526,236,5526,118,112], [21,5749,795644640,5749,260,5749,135,132],
      [22,5677,801712829,5677,263,5677,116,109], [23,6852,967887459,6852,316,6852,147,140], [24,5872,675913835,5872,224,5872,106,99], [25,6065,636713772,6065,196,6065,76,74],
      [26,5742,526717175,5742,175,5742,63,57], [27,3458,427651416,3458,169,3458,82,78], [28,3585,459705604,3585,239,3585,100,98], [29,3332,470140256,3332,278,3332,150,148],
      [30,4302,629701973,4302,268,4302,129,124], [31,3371,476106853,3371,270,3371,158,154],
    ],
    "2018-02": [
      [1,2982,339913074,2982,279,2982,149,149], [2,2387,257564753,2387,148,2387,51,48], [3,3403,453374525,3403,243,3403,123,121], [4,4264,585444234,4264,327,4264,159,153],
      [5,3830,504431274,3830,273,3830,120,118], [6,3571,498308062,3571,262,3571,135,132], [7,3030,380208088,3030,253,3030,126,124], [8,2544,262467147,2544,225,2544,110,106],
      [9,3017,410133531,3017,219,3017,117,114], [10,2914,436539245,2914,198,2914,109,104], [11,2962,464350078,2962,217,2962,121,119], [12,2881,430964116,2881,194,2881,85,85],
      [13,3606,553048667,3606,284,3606,160,156], [14,2786,343487973,2786,223,2786,119,117], [15,2300,247228036,2300,207,2300,100,100], [16,2786,350759556,2786,246,2786,117,114],
      [17,2971,409783010,2971,203,2971,91,88], [18,3062,434648772,3062,260,3062,115,114], [19,3053,429248440,3053,262,3053,121,117], [20,3336,489133466,3336,322,3336,175,170],
      [21,2826,336122883,2826,275,2826,148,145], [22,2333,236248732,2333,242,2333,114,109], [23,2908,428976170,2908,218,2908,79,74], [24,2798,385736612,2798,227,2798,112,109],
      [25,2771,388438116,2771,197,2771,76,74], [26,2789,387303361,2789,302,2789,158,155], [27,3274,491908810,3274,303,3274,109,107], [28,2681,334908530,2681,232,2681,102,99],
    ],
    "2018-03": [
      [1,2402,243780402,2402,291,2402,168,165], [2,2932,422733339,2932,263,2932,108,105], [3,3111,454577836,3111,240,3111,112,107], [4,3057,529838119,3057,287,3057,165,164],
      [5,3975,560621201,3975,344,3975,163,162], [6,4317,614500449,4317,403,4317,234,231], [7,3209,397885405,3209,336,3209,183,181], [8,2584,269940159,2584,206,2584,85,82],
      [9,3223,418562185,3223,284,3223,120,119], [10,3158,496993130,3158,223,3158,111,108], [11,3130,455439511,3130,232,3130,118,116], [12,2913,396014465,2913,274,2913,145,145],
      [13,3267,465879390,3267,273,3267,152,146], [14,2744,323722689,2744,230,2744,94,93], [15,2304,216787895,2304,208,2304,135,131], [16,3122,457877527,3122,270,3122,120,118],
      [17,3054,421229519,3054,254,3054,110,108], [18,3456,544175974,3456,296,3456,144,143], [19,3006,450696637,3006,254,3006,125,123], [20,3166,461531280,3166,248,3166,100,98],
      [21,2688,323006029,2688,241,2688,113,109], [22,2204,233725847,2204,174,2204,66,65], [23,2863,342179778,2863,215,2863,105,105], [24,2970,385221843,2970,229,2970,95,89],
      [25,2934,379160917,2934,202,2934,81,79], [26,3350,568699663,3350,251,3350,116,116], [27,3574,567179937,3574,342,3574,187,185], [28,2661,346348014,2661,250,2661,125,125],
      [29,2549,308657586,2549,226,2549,99,99], [30,3021,456236416,3021,220,3021,75,75], [31,3226,503736598,3226,244,3226,114,113],
    ],
    "2018-04": [
      [1,3353,558790385,3353,303,3353,132,129], [2,4007,634343626,4007,353,4007,180,177], [3,6252,1000660400,6252,376,6252,147,143], [4,4524,582021197,4524,338,4524,151,143],
      [5,2931,347501140,2931,215,2931,81,77], [6,3711,541885931,3711,331,3711,150,146], [7,3243,455987433,3243,230,3243,91,86], [8,3102,471890446,3102,285,3102,135,130],
      [9,3666,515023744,3666,293,3666,129,126], [10,3301,490794986,3301,270,3301,105,103], [11,3052,398940919,3052,241,3052,100,95], [12,2500,292781787,2500,195,2500,68,67],
      [13,3166,439746327,3166,267,3166,105,102], [14,3101,417752470,3101,233,3101,97,95], [15,3115,464152606,3115,240,3115,111,110], [16,3034,436601522,3034,285,3034,132,129],
      [17,3221,475316653,3221,320,3221,152,151], [18,2809,337977290,2809,272,2809,127,126], [19,2287,257127394,2287,209,2287,96,95], [20,3151,470397391,3151,259,3151,133,130],
      [21,3018,423710626,3018,253,3018,117,113], [22,3180,452889587,3180,258,3180,102,98], [23,3225,445948993,3225,381,3225,139,137], [24,3227,476873308,3227,400,3227,161,141],
      [25,2758,325622347,2758,331,2758,150,129], [26,2461,262452812,2461,360,2461,139,124], [27,3111,441217931,3111,391,3111,163,132], [28,3042,425320630,3042,425,3042,194,159],
      [29,3179,412130140,3179,380,3179,117,91], [30,3300,463689717,3300,420,3300,145,108],
    ],
    "2018-05": [
      [1,3941,598865311,3941,407,3941,181,144], [2,3017,392234260,3017,307,3017,121,100], [3,2507,260682755,2507,209,2507,64,53], [4,3390,496399087,3390,307,3390,128,110],
      [5,4202,573122168,4202,305,4202,89,66], [6,3467,489319958,3467,403,3467,148,128], [7,3051,400148469,3051,285,3051,102,92], [8,3335,463336095,3335,298,3335,84,66],
      [9,2507,297368135,2507,253,2507,69,47], [10,2348,233850684,2348,263,2348,130,108], [11,2807,384244676,2807,225,2807,95,71], [12,2822,385329966,2822,302,2822,105,82],
      [13,2752,397553675,2752,249,2752,108,80], [14,2687,361934478,2687,281,2687,136,113], [15,2937,425587081,2937,293,2937,103,77], [16,2429,296648924,2429,206,2429,90,68],
      [17,2048,228299408,2048,237,2048,73,56], [18,2914,386546758,2914,206,2914,69,46], [19,2846,372342074,2846,261,2846,112,88], [20,2769,393760073,2769,243,2769,61,41],
      [21,2629,368319931,2629,277,2629,103,80], [22,3000,449601947,3000,289,3000,131,92], [23,2391,323239653,2391,237,2391,103,74], [24,2064,237400732,2064,194,2064,71,55],
      [25,2718,388563951,2718,216,2718,90,58], [26,2668,369276822,2668,217,2668,67,45], [27,2990,402561909,2990,284,2990,98,68], [28,2718,412021493,2718,297,2718,79,53],
      [29,3060,436821884,3060,334,3060,86,62], [30,2289,294868249,2289,212,2289,66,45], [31,2209,251966344,2209,250,2209,69,47],
    ],
    "2018-06": [
      [1,3101,476054036,3101,320,3101,99,82], [2,3896,545814622,3896,336,3896,120,86], [3,3105,449279018,3105,318,3105,126,100], [4,3783,526717001,3783,331,3783,94,63],
      [5,3352,508477424,3352,376,3352,119,96], [6,2575,373964702,2575,260,2575,54,35], [7,2259,237301040,2259,251,2259,69,46], [8,3048,405959988,3048,259,3048,81,53],
      [9,2845,371349244,2845,289,2845,89,72], [10,2878,400343736,2878,280,2878,85,62], [11,2854,400403776,2854,329,2854,68,57], [12,3233,462626958,3233,374,3233,114,89],
      [13,2880,355112260,2880,370,2880,136,91], [14,2988,326212245,2988,337,2988,77,62], [15,3038,415405962,3038,340,3038,73,55], [16,2931,406088437,2931,284,2931,94,71],
      [17,3020,417493890,3020,322,3020,119,87], [18,2948,420840897,2948,345,2948,116,91], [19,3191,478506367,3191,359,3191,146,102], [20,2409,290520327,2409,269,2409,101,60],
      [21,2795,295927637,2795,473,2795,68,50], [22,3160,440549043,3160,253,3160,81,59], [23,2866,403437858,2866,379,2866,142,118], [24,2837,401191665,2837,319,2837,87,65],
      [25,2683,391878633,2683,271,2683,108,75], [26,3032,476897807,3032,329,3032,145,115], [27,2364,288088827,2364,247,2364,109,82], [28,2068,221811808,2068,262,2068,88,70],
      [29,2177,242488951,2177,209,2177,66,42], [30,2618,401072075,2618,290,2618,98,74],
    ],
  };
  // 1 July reference is separate from the August ledger and series.
  const augustReference = {value: 422578.544, transactions: 2739, alerted: 317};
  let newestMonth = testMonth;
  let monthChoices = "";
  let monthlyRevision = "";
  let active;
  let request;

  function breakdown(id, rows, maximum, formatter, empty) {
    const target = byId(id);
    if (!rows.length) {
      target.replaceChildren(element("p", empty, "explorer-empty"));
      return;
    }
    const list = element("dl", null, "breakdown-list business-rank");
    for (const {label, value, context} of rows) {
      const item = element("div", null, "breakdown-item");
      const caption = element("dt", null, "business-rank-title");
      caption.append(element("span", label), element("strong", formatter(value)));
      const track = element("span", null, "breakdown-track");
      track.setAttribute("aria-hidden", "true");
      const fill = element("i", null, "plot-fill plot-teal");
      fill.style.width = (maximum ? Math.abs(value) / maximum * 100 : 0) + "%";
      track.append(fill);
      const barRow = element("dd", null);
      barRow.append(track);
      item.append(caption, barRow);
      if (context) item.append(element("small", context, "business-table-note"));
      list.append(item);
    }
    target.replaceChildren(list);
  }

  function cards(id, metrics) {
    byId(id).replaceChildren(...metrics.map(([label, value, detail]) => {
      const tile = element("article", null, "metric");
      tile.append(element("span", label), element("strong", value));
      if (detail) tile.append(element("small", detail));
      return tile;
    }));
  }

  function table(id, headers, rows, empty) {
    const parent = byId(id);
    if (!rows.length) {
      parent.replaceChildren(element("p", empty, "explorer-empty business-table-empty"));
      return;
    }
    const wrapper = element("div", null, "table-scroll");
    const result = element("table");
    const heading = result.createTHead().insertRow();
    for (const header of headers) {
      const cell = element("th", header.label ?? header, header.number ? "num" : undefined);
      cell.scope = "col";
      heading.append(cell);
    }
    const body = result.createTBody();
    for (const values of rows) {
      const row = body.insertRow();
      values.forEach((value, index) => {
        if (value instanceof HTMLTableCellElement) {
          row.append(value);
          return;
        }
        const cell = element("td", null, headers[index].number ? "num" : undefined);
        if (value instanceof Node) cell.append(value);
        else cell.textContent = value;
        row.append(cell);
      });
    }
    wrapper.append(result);
    parent.replaceChildren(wrapper);
  }

  function numeric(label) {
    return { label, number: true };
  }

  function plotLine(id, rows, series, formatter, empty, axisFormatter = compact.format) {
    const parent = byId(id);
    charts.get(id)?.disconnect();
    charts.delete(id);
    const pointValue = (row, line) => row[line.key];
    const partialPoint = (row, line) => row[line.partialKey ?? "partial"];
    const values = rows.flatMap((row) => series.map((line) => pointValue(row, line))).filter(Number.isFinite);
    if (!values.length) {
      parent.replaceChildren(element("p", empty, "explorer-empty"));
      return;
    }
    const canvas = element("canvas");
    canvas.tabIndex = 0;
    canvas.setAttribute("aria-label", "Biểu đồ. Dùng phím trái và phải để đọc từng mốc.");
    const note = element("p", null, "business-chart-output");
    note.setAttribute("aria-live", "polite");
    const legend = element("ul", null, "plot-legend business-legend");
    for (const line of series) {
      const item = element("li");
      const marker = element("i");
      marker.style.setProperty("--series-color", line.color);
      item.append(marker, element("span", line.label));
      legend.append(item);
    }
    legend.hidden = series.length === 1;
    const drilldown = element("a", "Tra cứu giao dịch tại mốc này", "chart-drilldown");
    drilldown.hidden = true;
    parent.replaceChildren(legend, canvas, note, drilldown);
    const ctx = canvas.getContext("2d");
    if (!ctx) return;
    const low = Math.min(0, ...values);
    const high = Math.max(1, ...values);
    const roughStep = (high - low) / 4;
    const magnitude = Math.max(1, 10 ** Math.floor(Math.log10(roughStep)));
    const step = magnitude * [1, 2, 5, 10].find((factor) => factor * magnitude >= roughStep);
    const min = Math.floor(low / step) * step;
    const max = Math.ceil(high / step) * step;
    const steps = Math.round((max - min) / step);
    let selected = rows.length - 1;
    let left, span;

    const render = () => {
      const {width, height} = canvas.getBoundingClientRect();
      if (!width || !height) return;
      const ratio = Math.min(window.devicePixelRatio || 1, 2);
      canvas.width = width * ratio;
      canvas.height = height * ratio;
      ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
      ctx.font = "12px system-ui";
      ctx.textAlign = "right";
      ctx.textBaseline = "middle";
      left = Math.max(ctx.measureText(axisFormatter(min)).width, ctx.measureText(axisFormatter(max)).width) + 12;
      const top = 12, bottom = height - 28;
      span = Math.max(1, width - left - 16);
      const x = (i) => left + (rows.length === 1 ? span / 2 : i * span / (rows.length - 1));
      const y = (v) => bottom - (v - min) / (max - min) * (bottom - top);
      for (let i = 0; i <= steps; i++) {
        const value = min + step * i;
        const pos = y(value);
        ctx.strokeStyle = "#dce5ec";
        ctx.lineWidth = 1;
        ctx.beginPath();
        ctx.moveTo(left, pos);
        ctx.lineTo(left + span, pos);
        ctx.stroke();
        ctx.fillStyle = "#526579";
        ctx.fillText(axisFormatter(value), left - 6, pos);
      }
      ctx.textBaseline = "alphabetic";
      const ticks = Math.min(rows.length - 1, Math.max(2, Math.floor(span / 82)));
      for (let i = 0; i <= ticks; i++) {
        const index = ticks ? Math.round(i * (rows.length - 1) / ticks) : 0;
        ctx.textAlign = i === 0 && ticks ? "left" : i === ticks && ticks ? "right" : "center";
        ctx.fillText(rows[index].tick, x(index), height - 8);
      }
      if (rows.length > 1) {
        ctx.strokeStyle = "#95a8ba";
        ctx.beginPath();
        ctx.moveTo(x(selected), top);
        ctx.lineTo(x(selected), bottom);
        ctx.stroke();
      }
      for (const line of series) {
        ctx.fillStyle = line.color;
        ctx.lineWidth = 2.1;
        for (let i = 1; i < rows.length; i++) {
          const previous = rows[i - 1], current = rows[i];
          const a = pointValue(previous, line);
          const b = pointValue(current, line);
          if (!Number.isFinite(a) || !Number.isFinite(b)) continue;
          ctx.strokeStyle = line.color;
          const provisional = partialPoint(current, line) || partialPoint(previous, line);
          ctx.setLineDash(provisional ? [5, 4] : (line.dash ?? []));
          ctx.beginPath();
          ctx.moveTo(x(i - 1), y(a));
          ctx.lineTo(x(i), y(b));
          ctx.stroke();
        }
        ctx.strokeStyle = line.color;
        ctx.setLineDash([]);
        rows.forEach((row, i) => {
          const value = pointValue(row, line);
          if (!Number.isFinite(value) || (rows.length > 28 && i !== selected && !partialPoint(row, line))) return;
          ctx.beginPath();
          ctx.arc(x(i), y(value), i === selected ? 4 : 2.8, 0, Math.PI * 2);
          if (partialPoint(row, line)) ctx.stroke();
          else ctx.fill();
        });
      }
      const chosen = rows[selected];
      const valuesAtPoint = series.filter((line) => Number.isFinite(pointValue(chosen, line)))
        .map((line) => {
          const suffix = line.partialKey && partialPoint(chosen, line) ? " (một phần kỳ)" : "";
          return `${line.label} ${formatter(pointValue(chosen, line))}${suffix}`;
        });
      const detail = chosen.partial ? "Tạm tính" : "";
      note.textContent = [chosen.label, ...(valuesAtPoint.length ? valuesAtPoint : ["Chưa có dữ liệu"]),
        detail].filter(Boolean).join(" · ");
      drilldown.hidden = !chosen.href;
      if (chosen.href) drilldown.href = chosen.href;
    };
    canvas.addEventListener("pointermove", (event) => {
      const fraction = (event.offsetX - left) / span;
      const index = Math.max(0, Math.min(rows.length - 1, Math.round(fraction * (rows.length - 1))));
      if (Number.isFinite(index) && index !== selected) {
        selected = index;
        render();
      }
    });
    canvas.addEventListener("keydown", (event) => {
      if (event.key !== "ArrowLeft" && event.key !== "ArrowRight") return;
      event.preventDefault();
      selected = Math.max(0, Math.min(rows.length - 1, selected + (event.key === "ArrowRight" ? 1 : -1)));
      render();
    });
    const observer = new ResizeObserver(render);
    charts.set(id, observer);
    observer.observe(canvas);
    render();
  }

  function monthLabel(month) {
    const [year, number] = month.split("-");
    return `${Number(number)}/${year}`;
  }

  function monthRange(month) {
    const [year, number] = month.split("-").map(Number);
    const last = new Date(Date.UTC(year, number, 0)).getUTCDate();
    return { from: `${month}-01`, to: `${month}-${last}` };
  }

  function updateMonths(data) {
    if (!data.first_date || !data.last_date) {
      const empty = element("option", "Chưa có giao dịch");
      empty.value = "";
      monthSelect.replaceChildren(empty);
      monthChoices = "";
      return;
    }
    const first = data.first_date.slice(0, 7);
    newestMonth = data.last_date?.slice(0, 7) ?? testMonth;
    const range = `${first} ${newestMonth} ${data.reference_ready}`;
    if (range === monthChoices) return;
    const selected = monthSelect.value;
    const latestOption = element("option", `Tháng mới nhất · ${monthLabel(newestMonth)}`);
    latestOption.value = "";
    const options = [latestOption];
    const cursor = new Date(`${newestMonth}-01T00:00:00Z`);
    const firstHistory = data.reference_ready ? Object.keys(historyDays)[0] : first;
    const earliest = first < firstHistory ? first : firstHistory;
    const firstDay = new Date(`${earliest}-01T00:00:00Z`);
    cursor.setUTCMonth(cursor.getUTCMonth() - 1);
    while (cursor >= firstDay) {
      const month = cursor.toISOString().slice(0, 7);
      const observed = month >= first;
      const historical = data.reference_ready && Object.hasOwn(historyDays, month);
      const unavailable = !observed && !historical;
      const label = `Tháng ${monthLabel(month)}`;
      const option = element("option", unavailable ? `${label} · Không có dữ liệu` : label);
      option.value = observed ? month : historical ? "history:" + month : "unavailable:" + month;
      option.disabled = unavailable;
      options.push(option);
      cursor.setUTCMonth(cursor.getUTCMonth() - 1);
    }
    monthSelect.replaceChildren(...options);
    if (options.some((option) => !option.disabled && option.value === selected)) monthSelect.value = selected;
    monthChoices = range;
  }

  function executiveRevision(snapshot) {
    if (!snapshot) return "";
    const latest = snapshot.last_event_time_ms == null ? testMonth
      : new Date(snapshot.last_event_time_ms).toISOString().slice(0, 7);
    const revision = [snapshot.session_id, snapshot.source_profile, snapshot.threshold, latest];
    if (!monthSelect.value || monthSelect.value === latest) {
      const { received, scored, alerts } = snapshot.stats;
      revision.push(received, scored, alerts, snapshot.verification.matched);
    }
    return revision.join("/");
  }

  function periodCell(row, historical) {
    const item = element("div");
    if (historical || row.unavailable) {
      item.append(element("span", row.label));
    } else {
      const link = element("a", row.label);
      link.href = `/live?date=${row.from_date}#tra-cuu`;
      item.append(link);
    }
    if (row.unavailable) item.append(element("small", "Chưa có dữ liệu giao dịch", "business-table-note"));
    if (row.partial) item.append(element("span", "Tạm tính", "status business-status"));
    item.append(element("small", fullDate(row.from_date), "business-table-note"));
    return item;
  }

  function executive(data, month, range, historical) {
    const total = data.totals;
    byId("executive-total-title").closest(".business-hero").classList.toggle("historical-hero", historical);
    text("executive-table-note", historical
      ? "Số liệu lịch sử theo ngày. Xem nguồn và phạm vi trong Đối soát."
      : "Bấm ngày để tra cứu từng giao dịch.");
    text("executive-total-title", `Tổng giá trị giao dịch ghi nhận trong tháng ${monthLabel(month)}`);
    const scope = `${fullDate(range.from)} – ${fullDate(range.to)} UTC`;
    const observed = historical ? `Dữ liệu lịch sử · ${fullDate(data.from_date)} – ${fullDate(data.to_date)} UTC`
      : !data.to_date ? "Chưa có giao dịch trong tháng" :
      data.last_date?.startsWith(month) ? `Đã nhận đến ${timestamp.format(data.through_ms)} UTC` : "";
    text("business-scope", [scope, observed].filter(Boolean).join(" · "));
    text("executive-amount", total.amount_count ? amounts(total.amount) : "—");
    const latestAlertDay = data.periods.filter((period) => period.alerted).at(-1)?.start;
    const alertLink = !historical && latestAlertDay ? `/live?date=${latestAlertDay}#rui-ro` : null;
    renderValues("executive-summary", [
      ["Giao dịch ghi nhận", counts(total.transactions)],
      ["Cảnh báo đã ghi", counts(total.alerted), alertLink],
      ["Tỷ lệ cảnh báo", rate(total.alerted, total.scored)],
      ["Độ phủ chấm điểm", rate(total.scored, total.transactions)],
    ]);
    const rows = data.periods.map((period) => {
      const label = shortDate(period.start);
      return { ...period, label, tick: label, partial: period.partial && period.start === data.last_date,
        href: historical ? null : `/live?date=${period.start}#tra-cuu`,
        value: period.amount_count || !period.transactions ? period.amount : null };
    });
    const comparison = data.month_comparison;
    let insight = "";
    if (comparison?.previous.amount > 0 && comparison.current.amount_count === comparison.current.transactions &&
        comparison.previous.amount_count === comparison.previous.transactions) {
      const delta = (comparison.current.amount - comparison.previous.amount) / comparison.previous.amount;
      const change = delta === 0 ? "bằng cùng kỳ tháng trước" :
        `${delta > 0 ? "tăng" : "giảm"} ${businessPercent.format(Math.abs(delta))} so với cùng kỳ tháng trước`;
      insight = `Giá trị ${change}, tính trên ${comparison.days} ngày trọn vẹn đầu mỗi tháng.`;
    } else if (rows.some((row) => row.partial)) {
      insight = "Ngày tạm tính mới ghi nhận một phần dữ liệu.";
    }
    text("executive-insight", insight);
    byId("executive-insight").hidden = !insight;
    const showReference = data.reference_ready && !historical && month === testMonth &&
      (!data.first_date || data.first_date === "2018-08-02");
    const reference = byId("executive-reference");
    reference.hidden = !showReference;
    if (showReference && !reference.firstChild) {
      const values = element("dl", null, "reference-metrics");
      for (const [label, value] of [
        ["Giá trị", amounts(augustReference.value)], ["Giao dịch", counts(augustReference.transactions)],
        ["Cảnh báo", counts(augustReference.alerted)],
      ]) {
        const cell = element("div");
        cell.append(element("dt", label), element("dd", value));
        values.append(cell);
      }
      reference.append(element("strong", "Tham chiếu ngày 01/07/2018"), values);
    }
    const chartSeries = (key, label, color) => [{key, label, color: historical ? historyColor : color}];
    plotLine("executive-value-chart", rows, chartSeries("value", "Giá trị ghi nhận", teal),
      amounts, "Chưa có số tiền cho khoảng này.", dollarsOnAxis);
    plotLine("executive-volume-chart", rows, chartSeries("transactions", "Giao dịch ghi nhận", blue),
      counts, "Chưa có giao dịch cho khoảng này.");
    const missingAugustFirst = {label: "01/08", from_date: "2018-08-01", unavailable: true, verified: 0};
    const ledger = showReference ? [missingAugustFirst, ...rows] : rows;
    table("executive-table", ["Ngày", numeric("Giá trị ($)"), numeric("Ghi nhận"), numeric("Đã chấm"), numeric("Cảnh báo"),
      numeric("Đã có nhãn"), numeric("Tổng số gian lận"), numeric("Số gian lận bắt được")], ledger.map((row) =>
      [periodCell(row, historical), amounts(row.value), counts(row.transactions), counts(row.scored),
        counts(row.alerted), counts(row.verified), row.verified ? counts(row.confirmed) : "Chưa có nhãn",
        row.verified ? counts(row.detected) : "Chưa có nhãn"]),
      "Chưa có giao dịch nào trong tháng.");
  }

  function historyMonth(month) {
    const totals = { transactions: 0, amountMilli: 0, scored: 0, alerted: 0, verified: 0, confirmed: 0 };
    const periods = historyDays[month].map(([day, transactions, amountMilli, scored, alerted, verified, confirmed, detected]) => {
      const date = `${month}-${String(day).padStart(2, "0")}`;
      totals.transactions += transactions;
      totals.amountMilli += amountMilli;
      totals.scored += scored;
      totals.alerted += alerted;
      totals.verified += verified;
      totals.confirmed += confirmed;
      return { start: date, from_date: date, transactions, amount: amountMilli / 1000,
        amount_count: transactions, scored, alerted, verified, confirmed, detected };
    });
    totals.amount = totals.amountMilli / 1000;
    totals.amount_count = totals.transactions;
    return { periods, totals, from_date: periods[0].start, to_date: periods.at(-1).start };
  }

  function periodBounds(iso, grain) {
    const start = new Date(`${iso}T00:00:00Z`);
    const month = start.getUTCMonth();
    if (grain === "week") start.setUTCDate(start.getUTCDate() - (start.getUTCDay() + 6) % 7);
    if (grain === "month") start.setUTCDate(1);
    if (grain === "quarter") start.setUTCMonth(month - month % 3, 1);
    const end = new Date(start);
    if (grain === "month" || grain === "quarter") end.setUTCMonth(end.getUTCMonth() + (grain === "month" ? 1 : 3));
    else end.setUTCDate(end.getUTCDate() + (grain === "week" ? 7 : 1));
    end.setUTCDate(end.getUTCDate() - 1);
    return [start.toISOString().slice(0, 10), end.toISOString().slice(0, 10)];
  }

  function historyComparison(grain) {
    const byPeriod = new Map();
    for (const month of Object.keys(historyDays)) {
      for (const [day, transactions, amountMilli] of historyDays[month]) {
        const date = `${month}-${String(day).padStart(2, "0")}`;
        const [start, end] = periodBounds(date, grain);
        const period = byPeriod.get(start) ?? {from_date: date, amountMilli: 0, transactions: 0};
        period.transactions += transactions;
        period.amountMilli += amountMilli;
        period.to_date = date;
        period.partial = period.from_date !== start || period.to_date !== end;
        byPeriod.set(start, period);
      }
    }
    return byPeriod;
  }

  function coverageRange(from, to) {
    return from === to ? fullDate(from) : `${fullDate(from)} – ${fullDate(to)}`;
  }

  function offsetDay(iso, days) {
    const date = new Date(`${iso}T00:00:00Z`);
    date.setUTCDate(date.getUTCDate() + days);
    return date.toISOString().slice(0, 10);
  }

  function comparisonCoverage(period, start, grain) {
    const cell = element("span", coverageRange(period.from_date, period.to_date));
    const [first, last] = periodBounds(start, grain);
    const gaps = [];
    if (period.from_date > first) gaps.push(coverageRange(first, offsetDay(period.from_date, -1)));
    if (period.to_date < last) gaps.push(coverageRange(offsetDay(period.to_date, 1), last));
    if (gaps.length) {
      cell.append(element("small", `Chưa có dữ liệu ngày ${gaps.join(" và ")}`, "business-table-note"));
    } else if (period.partial) {
      cell.append(element("small", "Có ngày chỉ ghi nhận một phần", "business-table-note"));
    }
    return cell;
  }

  function comparison(data, grain) {
    const history = data.reference_ready ? historyComparison(grain) : new Map();
    const live = new Map(data.periods.map((period) => [period.start, period]));
    const missing = excludedMonth + "-01";
    const keys = new Set([...history.keys(), ...live.keys()]);
    if (data.reference_ready && grain === "month") keys.add(missing);
    const sorted = [...keys].sort();
    for (let cursor = sorted[0]; cursor && cursor < sorted.at(-1);) {
      const next = new Date(`${periodBounds(cursor, grain)[1]}T00:00:00Z`);
      next.setUTCDate(next.getUTCDate() + 1);
      cursor = next.toISOString().slice(0, 10);
      keys.add(cursor);
    }
    const rows = [...keys].sort().map((start) => {
      const reference = history.get(start);
      const observed = live.get(start);
      const [year, number] = start.split("-").map(Number);
      const label = {quarter: `Q${Math.ceil(number / 3)}/${year}`, month: monthLabel(start.slice(0, 7)),
        week: `Tuần từ ${fullDate(start)}`, day: fullDate(start)}[grain];
      const tick = {quarter: `Q${Math.ceil(number / 3)}/${String(year).slice(-2)}`,
        month: `T${number}/${String(year).slice(-2)}`, week: shortDate(start), day: shortDate(start)}[grain];
      return { start, label, tick, reference, observed,
        historicalAmount: reference ? reference.amountMilli / 1000 : null,
        historicalCount: reference?.transactions, historicalPartial: reference?.partial,
        liveAmount: observed && (observed.amount_count || !observed.transactions) ? observed.amount : null,
        liveCount: observed?.transactions, livePartial: observed?.partial,
      };
    });
    const compareSeries = (historyKey, liveKey, color) => [
      ...(data.reference_ready ? [{ key: historyKey, label: "Lịch sử", color: historyColor, dash: [5, 4], partialKey: "historicalPartial" }] : []),
      { key: liveKey, label: "Giao dịch tiếp nhận", color, partialKey: "livePartial" },
    ];
    plotLine("comparison-value-chart", rows, compareSeries("historicalAmount", "liveAmount", teal),
      amounts, "Chưa có giá trị giao dịch.", dollarsOnAxis);
    plotLine("comparison-volume-chart", rows, compareSeries("historicalCount", "liveCount", blue),
      counts, "Chưa có giao dịch.");
    const intakeFrom = data.first_date ? ` · Tiếp nhận từ ${fullDate(data.first_date)} UTC` : "";
    text("business-scope", data.reference_ready
      ? `Lịch sử tháng 01–06/2018 · Tháng 07/2018 thiếu dữ liệu báo cáo${intakeFrom}`
      : data.first_date ? `Trong phiên · ${fullDate(data.first_date)} – ${fullDate(data.last_date)} UTC` : "Chưa có giao dịch");
    table("comparison-table", ["Kỳ", numeric("Giá trị giao dịch ($)"), numeric("Số giao dịch"), "Phạm vi ghi nhận"],
      rows.map((row) => {
        const period = row.observed ?? row.reference;
        const label = element("span", row.label, period ? undefined : "history-missing");
        if (!period) {
          const message = element("td", "Không có dữ liệu");
          message.colSpan = 3;
          return [label, message];
        }
        const amount = row.observed ? row.liveAmount : row.historicalAmount;
        const display = amount == null ? "Thiếu số tiền" : amounts(amount);
        return [label, display, counts(period.transactions), comparisonCoverage(period, row.start, grain)];
      }), "Chưa có dữ liệu theo kỳ.");
  }

  function portfolio(data) {
    const total = data.totals;
    cards("portfolio-metrics", [
      ["Nhóm sản phẩm", counts(data.products.length)], ["Giao dịch đã chấm", counts(total.scored)],
      ["Tỷ lệ cảnh báo", rate(total.alerted, total.scored)], ["Độ phủ nhãn", rate(total.verified, total.scored)],
    ]);
    const shown = data.products.filter((product) => product.amount_count).slice(0, 10);
    breakdown("portfolio-value", shown.map((row) => ({label: row.product, value: row.amount,
      context: `${counts(row.transactions)} giao dịch · ${rate(row.amount, total.amount)} giá trị`})),
      Math.max(0, ...shown.map((item) => Math.abs(item.amount))), amounts, "Chưa có giá trị theo nhóm sản phẩm.");
    const bands = ["Dưới 25 $", "25 đến dưới 75 $", "75 đến dưới 200 $", "Từ 200 $", "Thiếu số tiền"];
    const scoredBands = data.bands.filter((row) => row.scored);
    breakdown("portfolio-alerts", scoredBands.map((row) => ({label: bands[row.band], value: row.alerted / row.scored,
      context: `${counts(row.alerted)} cảnh báo / ${counts(row.scored)} giao dịch`})),
      Math.max(0, ...scoredBands.map((row) => row.alerted / row.scored)), (value) => businessPercent.format(value),
      "Chưa có giao dịch trong các khoảng tiền.");
    table("portfolio-table", ["Nhóm sản phẩm", numeric("Giá trị ($)"), numeric("Ghi nhận"), numeric("Đã chấm"), numeric("Cảnh báo"),
      numeric("Độ phủ nhãn"), numeric("Gian lận có nhãn"), numeric("Được cảnh báo / Có nhãn gian lận")],
      data.products.map((row) => [row.product, row.amount_count ? amounts(row.amount) : "—", counts(row.transactions), counts(row.scored),
        counts(row.alerted), rate(row.verified, row.scored), row.verified ? counts(row.confirmed) : "—",
        row.confirmed ? `${counts(row.detected)}/${counts(row.confirmed)}` : "—"]),
      "Chưa có giao dịch trong khoảng xem.");
  }

  function operations(data) {
    const {awaiting_decision, awaiting_storage, outcomes_first, history_first, dlq} = data.counts;
    cards("operations-metrics", [
      ["Chờ kết quả xử lý", counts(awaiting_decision), `${counts(outcomes_first + history_first)} bản ghi chờ ghép nguồn`],
      ["Đã chấm · chờ lưu", data.cassandra ? counts(awaiting_storage) : "—"],
      ["Bản tin cần kiểm tra", counts(dlq)], ["Bản tin chờ lâu nhất",
        data.oldest_pending_ms == null ? "—" : counts(Math.floor(data.oldest_pending_ms / 1000)) + " giây"],
    ]);
    const lines = [{key:"received", label:"Tầng đệm nhận", color:blue}, {key:"decided", label:"Kết quả đã ghi", color:teal, dash:[4,3]}];
    if (data.cassandra) lines.push({key:"stored", label:"Lưu vào kho", color:amber, dash:[1,3]});
    plotLine("operations-flow", data.minutes.map((item, index) => ({...item,
      tick: axisTime.format(item.start_ms), label: axisTime.format(item.start_ms) + " UTC",
      partial: index === data.minutes.length - 1})), lines, counts, "Chưa ghi nhận bản tin.");
    const stages = [["flink_total", "Flink từ lúc nhận"], ["pre_rpc", "Trước khi gọi bộ chấm"],
      ["rpc", "Gọi bộ chấm"], ["kafka_to_commit", "Tầng đệm → monitor thấy kết quả"]];
    if (data.cassandra) stages.push(["kafka_to_cassandra", "Tầng đệm → kho giao dịch"]);
    table("operations-latency", ["Chặng", numeric("p50 (ms)"), numeric("p95 (ms)"), numeric("p99 (ms)"), numeric("Mẫu")],
      stages.map(([key,label]) => [label, ...["p50","p95","p99","samples"].map((name) => counts(data.latency[key]?.[name]))]),
      "Chưa có mẫu độ trễ.");
    const entries = Object.entries(data.reasons).sort((a, b) => b[1] - a[1]);
    breakdown("operations-dlq", entries.map(([code, value]) => ({label: reasons[code] ?? code, value})),
      Math.max(0, ...entries.map((entry) => entry[1])), counts, "Chưa có bản tin cần kiểm tra trong phiên.");
    const mib = (value) => number.format(value / 1048576) + " MiB";
    const storage = data.capacity;
    const notes = [data.through_ms != null ? `30 ô phút đến ${timestamp.format(data.through_ms)} UTC` : "Chưa có mốc xử lý",
      "SQLite " + mib(storage.monitor_bytes), "Đĩa trống " + mib(storage.free_bytes)];
    if (storage.estimated_remaining_bytes != null) notes.push("SQLite ước tính cần thêm " + mib(storage.estimated_remaining_bytes));
    if (storage.warning) notes.unshift("Cảnh báo thiếu dung lượng lưu phiên");
    text("business-scope", notes.join(" · "));
  }

  function audit(data) {
    const c = data.counts;
    const check = data.reconciliation;
    const diff = (value) => value.sample.length
      ? `${counts(value.count)} · offset ${value.sample.join(", ")}` : counts(value.count);
    cards("audit-metrics", [
      ["Đã nhận từ nguồn", counts(c.received), "Theo vị trí từng bản ghi"],
      ["Có điểm rủi ro", counts(c.scored)], ["Cần kiểm tra", counts(c.dlq)],
      ["Chưa có kết quả", counts(c.unresolved)],
    ]);
    renderValues("audit-evidence", [
      ["Khoảng vị trí nguồn", c.min_offset == null ? "—" : `${c.min_offset} → ${c.max_offset}`],
      ["Đã lưu vào kho", data.cassandra ? counts(c.stored) : "—"],
      ["Kết quả đang đợi đối chiếu với nguồn", counts(c.outcomes_first)],
      ["Lịch sử chưa có nguồn hoặc quyết định", counts(c.history_first)],
      ["Đã chấm · chờ lưu", counts(c.awaiting_storage)],
      ["Bản tin cách ly", counts(c.quarantined)],
      ...data.quarantine.map((row) => [`${row.topic} · ${row.partition}/${row.offset}`, row.reason]),
      ["Đối soát theo offset ACK", check.status === "matched" ? "Đã khớp phần đã phát" : check.reason || "Chờ kết thúc phát"],
      ...(check.ack_only ? [["ACK chưa thấy ở đầu vào", diff(check.ack_only)],
        ["Đầu vào chưa có ACK", diff(check.source_only)]] : []),
      ["Ngưỡng cảnh báo đang dùng", score.format(data.threshold)],
    ]);
    renderValues("audit-technical", [
      ["Loại nguồn", "Phát lại dữ liệu giao dịch lịch sử"], ["Tệp dữ liệu", data.source.file || "—"],
      ["Phạm vi tiếp nhận", data.source.first_date ? `${fullDate(data.source.first_date)} – ${fullDate(data.source.last_date)} UTC` : "—"],
      ["Tốc độ phát", data.source.speed == null ? "—" : number.format(data.source.speed) + "×"],
      ["Nguồn nhãn của phiên", data.source.labels_available ? "Có nguồn đối soát" : "Chưa có nhãn"],
      ["Phân loại nguồn", data.source_profile], ["Phạm vi mô hình", data.protocol.protocol],
      ...(data.reference_ready ? [["Tham chiếu tháng 8", "Train hồi cứu ngày 01/07/2018 · ngưỡng 0,04522544"]] : []),
      ["Top 250 giao dịch mỗi ngày · đã chọn", counts(data.review_policies.transactions.selected)],
      ["Top nhóm theo ngày đã chốt · có đủ nhãn / đã chọn",
        counts(data.review_policies.closed_proxies.fully_labeled) + " / " + counts(data.review_policies.closed_proxies.selected)],
      ["Số giao dịch thiếu khóa nhóm", counts(data.review_policies.closed_proxies.missing_proxy_rows)],
      ["Tỷ lệ nhóm có gian lận trong số đủ nhãn", format(businessPercent, data.review_policies.closed_proxies["ProxyPrecision@K"])],
      ["Mã phiên", data.run_id], ["Phiên bản mô hình", data.model],
      ["Mã kiểm chứng SHA-256", data.bundle_hash], ["Ngưỡng mặc định", score.format(data.default_threshold)],
    ]);
    table("audit-exceptions", ["Giao dịch hoặc vị trí nguồn", "Trạng thái", "Lý do"], data.exceptions.map((row) => {
      const detail = element("button", transactionId(row), "transaction-link");
      detail.type = "button";
      detail.addEventListener("click", () => openDetail(row.offset));
      const label = !row.source_seen ? "Chờ ghép nguồn" :
        row.status === "SCORED" ? "Chờ lưu" : row.status === "DLQ" ? "Cần kiểm tra" : "Chờ kết quả";
      return [detail, label, reasons[row.reason] ?? row.reason ?? "—"];
    }), "Chưa có ngoại lệ trong các bản tin đã đối soát.");
    table("audit-groups", ["Vai trò", "Ngưỡng", "Đã chấm", "Có nhãn", "Chờ nhãn", "Thiếu nhãn", "DLQ", "Precision", "Recall"],
      data.replay_groups.map((row) => [row.data_role, format(score, row.threshold), counts(row.scored),
        counts(row.matched), counts(row.pending), counts(row.unavailable), counts(row.dlq),
        format(businessPercent, row.precision), format(businessPercent, row.recall)]),
      "Chưa có giao dịch để kiểm chứng.");
    table("audit-policy", ["Thời điểm (UTC)", numeric("Ngưỡng trước"), numeric("Ngưỡng sau")],
      data.changes.map((row) => [format(timestamp, row.changed_at_ms), row.prior, row.applied]),
      "Chưa ghi nhận lần đổi ngưỡng nào trong nhật ký của phiên.");
    text("business-scope", "Đối chiếu trên toàn bộ bản tin đã tiếp nhận.");
  }

  function quality(data) {
    const {observed, missing_id, unusable_time, missing_amount} = data.receipt;
    const {scored, matched, pending, unavailable} = data.verification;
    cards("quality-metrics", [
      ["Bản tin đã nhận", counts(observed)], ["Có mã giao dịch", rate(observed - missing_id, observed)],
      ["Có giờ hợp lệ", rate(observed - unusable_time, observed)], ["Có giá trị giao dịch", rate(observed - missing_amount, observed)],
    ]);
    breakdown("quality-input", [
      {label:"Thiếu mã giao dịch", value: missing_id}, {label:"Thiếu hoặc sai giờ", value: unusable_time},
      {label:"Thiếu giá trị giao dịch", value: missing_amount},
    ], observed, counts, "Chưa có dữ liệu nguồn.");
    const labeled = (label, value) => ({label, value, context: `${rate(value, scored)} trên ${counts(scored)} giao dịch đã có điểm`});
    breakdown("quality-labels", scored ? [
      labeled("Đã có kết quả xác minh", matched), labeled("Đang chờ xác minh", pending),
      labeled("Thiếu nguồn xác minh", unavailable),
    ] : [], scored, counts, "Chưa có giao dịch được đánh giá.");
    text("business-scope", "Thống kê trên toàn bộ dữ liệu đã tiếp nhận.");
  }

  const display = {portfolio, operations, audit, quality};

  function updateDates(data) {
    for (const input of [from, to]) {
      input.min = data.first_date ?? "";
      input.max = data.last_date ?? "";
    }
    if (data.from_date && data.to_date) {
      text("business-scope", `Phạm vi ${fullDate(data.from_date)} – ${fullDate(data.to_date)} UTC · Mốc giao dịch ${timestamp.format(data.through_ms)} UTC`);
    } else {
      text("business-scope", "Chưa có giao dịch trong khoảng ngày.");
    }
  }

  let lastReconciliation;
  function reconciliationRevision(snapshot) {
    if (!snapshot) return "";
    const {session_id, phase, threshold, reconciliation, stats} = snapshot;
    return JSON.stringify([session_id, phase, threshold, reconciliation, stats]);
  }

  async function load() {
    request?.abort();
    if (!active) return;
    const {dataset: {businessView: view}} = active;
    const controller = new AbortController();
    request = controller;
    const compareGrain = view === "comparison" ? comparisonGrain.value : null;
    const params = new URLSearchParams({view: compareGrain ? "executive" : view});
    const selection = monthSelect.value;
    const historical = selection.startsWith("history:");
    const month = view === "executive" ? (historical ? selection.slice(8) : selection || newestMonth) : null;
    const range = month ? monthRange(month) : null;
    const revision = month ? executiveRevision(state.snapshot) : "";
    const checkRevision = reconciliationRevision(state.snapshot);
    if (range) {
      params.set("from", range.from);
      params.set("to", range.to);
      params.set("grain", "day");
      if (!historical) params.set("comparison", "elapsed_month");
    } else if (compareGrain) {
      params.set("grain", compareGrain);
    } else if (view === "portfolio") {
      if (from.value) params.set("from", from.value);
      if (to.value) params.set("to", to.value);
    }
    byId("business-error").hidden = true;
    byId("business-submit").disabled = true;
    business.setAttribute("aria-busy", "true");
    try {
      const response = await fetch("/api/live/insights?" + params, {
        signal: AbortSignal.any([controller.signal, AbortSignal.timeout(8000)]),
      });
      const result = await response.json();
      if (!response.ok) throw new Error(result.error ?? "Không tải được dữ liệu.");
      if (request !== controller) return;
      if (month) {
        updateMonths(result);
        if ((historical && !result.reference_ready) || (!historical && month !== (monthSelect.value || newestMonth))) {
          load();
          return;
        }
        executive(historical ? historyMonth(month) : result, month, range, historical);
        monthlyRevision = revision;
      } else if (compareGrain) {
        comparison(result, compareGrain);
      } else {
        if (view === "portfolio") updateDates(result);
        display[view](result);
        if (view === "operations" || view === "audit") lastReconciliation = checkRevision;
      }
    } catch (error) {
      if (request === controller && !controller.signal.aborted) {
        text("business-error", error instanceof TypeError ? "Mất kết nối. Hãy cập nhật lại." : error.message);
        byId("business-error").hidden = false;
      }
    } finally {
      if (request === controller) {
        byId("business-submit").disabled = false;
        business.setAttribute("aria-busy", "false");
      }
    }
  }

  function route() {
    active = links.find((link) => link.hash === location.hash);
    business.hidden = !active;
    for (const link of links) byId(link.hash.slice(1)).hidden = link !== active;
    if (!active) {
      request?.abort();
      return;
    }
    const view = active.dataset.businessView;
    text("business-title", views[view][0]);
    text("business-subtitle", views[view][1]);
    text("business-scope", "");
    byId("business-dates").hidden = view !== "portfolio";
    byId("business-month-field").hidden = view !== "executive";
    byId("comparison-grain-field").hidden = view !== "comparison";
    load();
  }

  form.addEventListener("submit", (event) => {
    event.preventDefault();
    load();
  });
  monthSelect.addEventListener("change", load);
  comparisonGrain.addEventListener("change", load);
  window.addEventListener("hashchange", route);
  setInterval(() => {
    if (document.hidden || byId("business-submit").disabled) return;
    const view = active?.dataset.businessView;
    const snapshot = state.snapshot;
    if (view === "executive") {
      if (executiveRevision(snapshot) !== monthlyRevision && !business.querySelector("canvas:focus, canvas:hover")) load();
      return;
    }
    if (!["operations", "audit"].includes(view) || business.contains(document.activeElement)) return;
    if (lastReconciliation !== reconciliationRevision(snapshot) ||
        (view === "operations" && (snapshot?.stats.awaiting_decision || snapshot?.stats.awaiting_storage))) load();
  }, 5000);
  route();
})();
