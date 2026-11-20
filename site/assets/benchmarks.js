(function () {
  "use strict";

  const DATA = window.FMP_BENCHMARK_DATA;
  if (!DATA || !Array.isArray(DATA.entries)) {
    return;
  }

  const state = {
    platform: "macos_arm64",
    topoSuite: "queues-spsc-64b",
    topoScale: "log",
    sweepMetric: "messages_per_second",
    sweepSize: 65536,
    latRegime: "active",
    latSuite: "queues-spsc-64b",
    bufView: "receive",
    bufQueue: "fast_multiprocessing.FixedSpscQueue",
    objView: "dict",
    ledgerPlatform: "macos_arm64",
    ledgerSuite: "all",
    ledgerSearch: "",
    ledgerSortCol: "messages_per_second",
    ledgerSortDir: "desc",
  };

  const SWEEP_SIZES = [64, 1024, 65536, 1048576];
  const SWEEP_SERIES = [
    {
      key: "bytes_copy",
      queue: "fast_multiprocessing.FixedSpscQueue",
      mode: "bytes_copy",
      label: "FixedSpscQueue (put/get)",
      color: "var(--ch3)",
      dash: "",
    },
    {
      key: "reusable_buffer",
      queue: "fast_multiprocessing.FixedSpscQueue",
      mode: "reusable_buffer",
      label: "FixedSpscQueue (put/get_into)",
      color: "var(--ch1)",
      dash: "",
    },
    {
      key: "zero_copy_claim",
      queue: "fast_multiprocessing.FixedSpscQueue",
      mode: "zero_copy_claim",
      label: "FixedSpscQueue (claim_put/claim_get)",
      color: "var(--ch2)",
      dash: "6 4",
    },
    {
      key: "simple",
      queue: "multiprocessing.SimpleQueue",
      mode: "bytes_copy",
      label: "mp.SimpleQueue",
      color: "var(--ch0)",
      dash: "",
    },
    {
      key: "mp",
      queue: "multiprocessing.Queue",
      mode: "bytes_copy",
      label: "mp.Queue",
      color: "var(--text-muted)",
      dash: "3 3",
    },
  ];

  function esc(val) {
    return String(val ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function mVal(entry, key) {
    if (!entry || !entry.metrics || !entry.metrics[key]) {
      return null;
    }
    const v = entry.metrics[key].median;
    return typeof v === "number" && Number.isFinite(v) ? v : null;
  }

  function mStat(entry, key) {
    if (!entry || !entry.metrics || !entry.metrics[key]) {
      return null;
    }
    return entry.metrics[key];
  }

  function fmtNum(v, decimals) {
    return v.toLocaleString("en-US", {
      minimumFractionDigits: decimals,
      maximumFractionDigits: decimals,
    });
  }

  function fmtRate(v) {
    if (v === null || v === undefined || !Number.isFinite(v)) {
      return "—";
    }
    if (v >= 1e9) {
      return (v / 1e9).toFixed(2) + "B";
    }
    if (v >= 1e6) {
      return (v / 1e6).toFixed(2) + "M";
    }
    if (v >= 1e3) {
      return (v >= 1e5 ? Math.round(v / 1e3) : (v / 1e3).toFixed(1)) + "k";
    }
    return Math.round(v).toLocaleString("en-US");
  }

  function fmtRateFull(entry) {
    const st = mStat(entry, "messages_per_second");
    if (!st) {
      return "—";
    }
    const med = fmtRate(st.median);
    if (entry.repeats > 1 && st.iqr > 0) {
      return med + " ± " + fmtRate(st.iqr) + " msgs/s";
    }
    return med + " msgs/s";
  }

  function fmtGib(v, isLogical) {
    if (v === null || v === undefined || !Number.isFinite(v)) {
      return "—";
    }
    let num;
    if (v >= 100) {
      num = Math.round(v).toLocaleString("en-US");
    } else if (v >= 10) {
      num = v.toFixed(2);
    } else if (v >= 0.1) {
      num = v.toFixed(2);
    } else {
      num = v.toFixed(3);
    }
    return num + " GiB/s" + (isLogical ? " logical" : "");
  }

  function fmtNs(v) {
    if (v === null || v === undefined || !Number.isFinite(v)) {
      return "—";
    }
    if (v < 10) {
      return v.toFixed(2) + " ns";
    }
    if (v < 1000) {
      return v.toFixed(1) + " ns";
    }
    return Math.round(v).toLocaleString("en-US") + " ns";
  }

  function fmtUs(v) {
    if (v === null || v === undefined || !Number.isFinite(v)) {
      return "—";
    }
    if (v >= 1000) {
      return fmtNum(v, 1) + " µs";
    }
    return v.toFixed(2) + " µs";
  }

  function fmtBytes(n) {
    if (n === null || n === undefined) {
      return "—";
    }
    if (n >= 1048576 && n % 1048576 === 0) {
      return n / 1048576 + " MiB";
    }
    if (n >= 1024 && n % 1024 === 0) {
      return n / 1024 + " KiB";
    }
    return n + " B";
  }

  function fmtSpeedup(x) {
    if (x === null || x === undefined || !Number.isFinite(x)) {
      return "—";
    }
    if (x >= 1000) {
      return "~" + Math.round(x).toLocaleString("en-US") + "×";
    }
    if (x >= 100) {
      return Math.round(x) + "×";
    }
    return x.toFixed(1) + "×";
  }

  function entriesFor(platform, suite) {
    return DATA.entries.filter(
      (e) => e.platform === platform && e.suite === suite
    );
  }

  function syncActiveButtons(attr, value) {
    document.querySelectorAll("[" + attr + "]").forEach((btn) => {
      btn.classList.toggle("active", btn.getAttribute(attr) === String(value));
    });
  }

  function renderMetricTiles(containerId, tiles) {
    const el = document.getElementById(containerId);
    if (!el) {
      return;
    }
    el.innerHTML = tiles
      .map(
        (t) =>
          '<div class="metric-tile">' +
          '<div class="metric-label">' +
          esc(t.label) +
          "</div>" +
          '<div class="metric-value tabular ' +
          esc(t.cls || "") +
          '">' +
          esc(t.value) +
          "</div>" +
          '<div class="metric-note">' +
          esc(t.note || "") +
          "</div>" +
          "</div>"
      )
      .join("");
  }

  function svgEl(tag, attrs, text) {
    const attrStr = Object.entries(attrs || {})
      .map(([k, v]) => k + '="' + esc(v) + '"')
      .join(" ");
    if (text !== undefined) {
      return "<" + tag + " " + attrStr + ">" + esc(text) + "</" + tag + ">";
    }
    return "<" + tag + " " + attrStr + "/>";
  }

  function renderHeroAndTldr() {
    const plat = DATA.platforms[state.platform];
    const hwEl = document.getElementById("heroHwMeta");
    const tagEl = document.getElementById("tldrHardwareTag");
    const gridEl = document.getElementById("tldrGrid");
    if (!plat || !gridEl) {
      return;
    }

    if (hwEl) {
      hwEl.innerHTML =
        "<span>" +
        esc(plat.cpu_detail) +
        " &middot; " +
        esc(plat.os_kernel) +
        " &middot; CPython " +
        esc(plat.python) +
        "</span>";
    }
    if (tagEl) {
      tagEl.textContent = plat.short_label + " · " + plat.repeats + " runs";
    }

    const spsc64 = entriesFor(state.platform, "queues-spsc-64b");
    const qFast = spsc64.find((e) => e.queue === "fast_multiprocessing.Queue");
    const qFixedSpsc = spsc64.find(
      (e) => e.queue === "fast_multiprocessing.FixedSpscQueue"
    );
    const qMp = spsc64.find((e) => e.queue === "multiprocessing.Queue");
    const packed = entriesFor(state.platform, "batch-fixed-spsc-packed")[0];
    const sweep1mClaim = entriesFor(state.platform, "payload-sweep-spsc").find(
      (e) => e.payload_size === 1048576 && e.mode === "zero_copy_claim"
    );
    const oobEntries = entriesFor(state.platform, "queues-oob-1m");
    const oobSpsc = oobEntries.find(
      (e) => e.queue === "fast_multiprocessing.ObjectQueue (spsc=True)"
    );
    const dictEntries = entriesFor(state.platform, "queues-dict-spsc");
    const dictSpsc = dictEntries.find(
      (e) => e.queue === "fast_multiprocessing.ObjectQueue (spsc=True)"
    );

    const bestSpsc = qFast || qFixedSpsc;
    const spscMps = mVal(bestSpsc, "messages_per_second");
    const spscRtt = mVal(bestSpsc, "roundtrip_p50_us");
    const mpRtt = mVal(qMp, "roundtrip_p50_us");
    const rttSpeedup = spscRtt && mpRtt ? mpRtt / spscRtt : null;

    const packedMps = mVal(packed, "messages_per_second");
    const packedNs = mVal(packed, "ns_per_message");
    const packedGib = mVal(packed, "gib_per_second");

    const claimMps = mVal(sweep1mClaim, "messages_per_second");
    const claimGib = mVal(sweep1mClaim, "gib_per_second");

    const oobSpd = oobSpsc ? oobSpsc.speedup_throughput : null;
    const dictSpd = dictSpsc ? dictSpsc.speedup_throughput : null;

    const torchQual = state.platform !== "macos_arm64" ? " (M4 Pro)" : "";

    gridEl.innerHTML =
      '<div class="tldr-item">' +
      '<span class="tldr-label">64 B SPSC (1P &rarr; 1C)</span>' +
      '<strong class="tabular">' +
      esc(fmtRate(spscMps)) +
      " msgs/s</strong>" +
      "<span>" +
      esc(fmtUs(spscRtt)) +
      " active RTT p50 &middot; " +
      esc(fmtSpeedup(bestSpsc && bestSpsc.speedup_throughput)) +
      " throughput / " +
      esc(fmtSpeedup(rttSpeedup)) +
      " lower RTT vs. stdlib</span>" +
      "</div>" +
      '<div class="tldr-item">' +
      '<span class="tldr-label">Packed Batch SPSC</span>' +
      '<strong class="tabular">' +
      esc(fmtRate(packedMps)) +
      " msgs/s</strong>" +
      "<span>" +
      esc(fmtNs(packedNs)) +
      " (" +
      esc(fmtGib(packedGib, false)) +
      ") via double-mapped <code>put_batch</code> &rarr; <code>get_batch_into</code></span>" +
      "</div>" +
      '<div class="tldr-item">' +
      '<span class="tldr-label">Zero-Copy 1 MiB Claim</span>' +
      '<strong class="tabular">' +
      esc(fmtRate(claimMps)) +
      " msgs/s</strong>" +
      "<span>" +
      esc(fmtGib(claimGib, true)) +
      " via <code>claim_put</code>/<code>claim_get</code> (8 B slot header only)</span>" +
      "</div>" +
      '<div class="tldr-item">' +
      '<span class="tldr-label">Objects &amp; PyTorch</span>' +
      '<strong class="tabular">' +
      esc(fmtSpeedup(dictSpd)) +
      " &ndash; " +
      esc(fmtSpeedup(oobSpd)) +
      "</strong>" +
      "<span><code>ObjectQueue</code> (dict " +
      esc(fmtSpeedup(dictSpd)) +
      ", 1 MiB <code>PickleBuffer</code> " +
      esc(fmtSpeedup(oobSpd)) +
      ") &amp; <code>TorchQueue</code> up to 8.2&times; MPSC" +
      torchQual +
      "</span>" +
      "</div>";
  }

  function renderTopo() {
    let rows = [];
    if (state.topoSuite === "packed-batches") {
      const b1 = entriesFor(state.platform, "batch-fixed-spsc-packed");
      const b2 = entriesFor(state.platform, "batch-spsc-packed");
      const b3 = entriesFor(state.platform, "batch-queue-mpsc-packed");
      const spscRef = entriesFor(state.platform, "queues-spsc-64b").filter(
        (e) =>
          e.queue === "fast_multiprocessing.FixedSpscQueue" ||
          e.queue === "multiprocessing.Queue"
      );
      rows = [...b1, ...b2, ...b3, ...spscRef];
    } else {
      rows = entriesFor(state.platform, state.topoSuite);
    }

    rows = rows
      .slice()
      .sort(
        (a, b) =>
          (mVal(b, "messages_per_second") || 0) -
          (mVal(a, "messages_per_second") || 0)
      );

    const bestFast = rows.find((e) => !e.is_stdlib);
    const mpRef =
      rows.find((e) => e.queue === "multiprocessing.Queue") ||
      entriesFor(state.platform, "queues-spsc-64b").find(
        (e) => e.queue === "multiprocessing.Queue"
      );

    const bestMps = mVal(bestFast, "messages_per_second");
    const mpMps = mVal(mpRef, "messages_per_second");
    const bestRtt = mVal(bestFast, "roundtrip_p50_us");
    const bestNs = mVal(bestFast, "ns_per_message");

    renderMetricTiles("topoMetrics", [
      {
        label: "Fastest Ring",
        value: fmtRateFull(bestFast),
        cls: "is-accent",
        note: bestFast ? bestFast.short_queue : "",
      },
      {
        label: "mp.Queue Baseline",
        value: fmtRateFull(mpRef),
        note:
          state.topoSuite === "packed-batches"
            ? "64 B SPSC single-msg reference"
            : "Same workload & platform",
      },
      {
        label: "Throughput Speedup",
        value: fmtSpeedup(bestFast ? bestFast.speedup_throughput : bestMps && mpMps ? bestMps / mpMps : null),
        cls: "is-good",
        note: "Median msgs/s ratio vs. mp.Queue",
      },
      {
        label: bestRtt !== null ? "Active 1P->1C RTT p50" : "Amortized Cost",
        value: bestRtt !== null ? fmtUs(bestRtt) : fmtNs(bestNs),
        cls: "is-accent",
        note:
          bestRtt !== null
            ? "Two-process echo ping-pong"
            : fmtGib(mVal(bestFast, "gib_per_second"), false),
      },
    ]);

    const svg = document.getElementById("topoSvg");
    if (!svg) {
      return;
    }

    const W = 920;
    const rowH = 44;
    const padTop = 26;
    const padBot = 36;
    const H = padTop + rows.length * rowH + padBot;
    svg.setAttribute("viewBox", "0 0 " + W + " " + H);

    const x0 = 264;
    const x1 = 684;
    const maxVal = Math.max(
      ...rows.map((r) => {
        const st = mStat(r, "messages_per_second");
        return st ? st.max || st.median : 1;
      })
    );
    const minVal = Math.min(
      ...rows.map((r) => {
        const st = mStat(r, "messages_per_second");
        return st ? Math.max(1, st.min || st.median) : 1;
      })
    );

    const logMin = Math.floor(Math.log10(Math.max(1000, minVal * 0.6)));
    const logMax = Math.ceil(Math.log10(maxVal * 1.15));

    function xPos(val) {
      if (state.topoScale === "linear") {
        return x0 + ((x1 - x0) * Math.max(0, val)) / (maxVal * 1.05);
      }
      const lv = Math.log10(Math.max(1, val));
      const frac = Math.max(0, Math.min(1, (lv - logMin) / (logMax - logMin)));
      return x0 + (x1 - x0) * frac;
    }

    const parts = [];
    // Grid lines
    if (state.topoScale === "log") {
      for (let exp = logMin; exp <= logMax; exp += 1) {
        const gx = x0 + ((x1 - x0) * (exp - logMin)) / (logMax - logMin);
        parts.push(
          svgEl("line", {
            x1: gx,
            y1: padTop - 6,
            x2: gx,
            y2: H - padBot + 4,
            stroke: "var(--border)",
            "stroke-width": 1,
          })
        );
        parts.push(
          svgEl(
            "text",
            {
              x: gx,
              y: H - 12,
              "text-anchor": "middle",
              fill: "var(--text-muted)",
              "font-size": 11,
              "font-family": "var(--font-mono)",
            },
            fmtRate(Math.pow(10, exp))
          )
        );
      }
    } else {
      const steps = 4;
      for (let i = 0; i <= steps; i += 1) {
        const v = (maxVal * 1.05 * i) / steps;
        const gx = xPos(v);
        parts.push(
          svgEl("line", {
            x1: gx,
            y1: padTop - 6,
            x2: gx,
            y2: H - padBot + 4,
            stroke: "var(--border)",
            "stroke-width": 1,
          })
        );
        parts.push(
          svgEl(
            "text",
            {
              x: gx,
              y: H - 12,
              "text-anchor": "middle",
              fill: "var(--text-muted)",
              "font-size": 11,
              "font-family": "var(--font-mono)",
            },
            fmtRate(v)
          )
        );
      }
    }

    parts.push(
      svgEl("line", {
        x1: x0,
        y1: padTop - 6,
        x2: x0,
        y2: H - padBot + 4,
        stroke: "var(--border-strong)",
        "stroke-width": 1.2,
      })
    );

    rows.forEach((row, idx) => {
      const st = mStat(row, "messages_per_second");
      if (!st) {
        return;
      }
      const cy = padTop + idx * rowH + rowH / 2;
      const barY = cy - 10;
      const barH = 20;
      const xEnd = xPos(st.median);
      const xMin = xPos(st.min);
      const xMax = xPos(st.max);
      const x25 = st.q25 != null ? xPos(st.q25) : xEnd;
      const x75 = st.q75 != null ? xPos(st.q75) : xEnd;
      const color = row.is_stdlib
        ? "var(--text-muted)"
        : row.queue.includes("FixedSpsc")
        ? "var(--ch3)"
        : "var(--accent)";

      let label = row.short_queue;
      if (state.topoSuite === "packed-batches") {
        if (row.suite.startsWith("batch-")) {
          label += row.topology === "mpsc" ? " (put_batch 4P->1C)" : " (put_batch 1P->1C)";
        } else {
          label += " (64 B single ref)";
        }
      }

      parts.push(
        svgEl(
          "text",
          {
            x: x0 - 10,
            y: cy + 4,
            "text-anchor": "end",
            fill: row.is_stdlib ? "var(--text-muted)" : "var(--text)",
            "font-size": 12,
            "font-weight": row.is_stdlib ? 400 : 500,
            "font-family": "var(--font-mono)",
          },
          label
        )
      );

      parts.push(
        svgEl("rect", {
          x: x0,
          y: barY,
          width: Math.max(2, xEnd - x0),
          height: barH,
          rx: 2,
          fill: color,
          "fill-opacity": row.is_stdlib ? 0.55 : 0.86,
        })
      );

      // Min-max whisker and q25-q75 IQR band when distinct
      if (Math.abs(xMax - xMin) > 2) {
        parts.push(
          svgEl("line", {
            x1: xMin,
            y1: cy,
            x2: xMax,
            y2: cy,
            stroke: "var(--ch2)",
            "stroke-width": 1.6,
          })
        );
        parts.push(
          svgEl("line", {
            x1: xMin,
            y1: cy - 4,
            x2: xMin,
            y2: cy + 4,
            stroke: "var(--ch2)",
            "stroke-width": 1.4,
          })
        );
        parts.push(
          svgEl("line", {
            x1: xMax,
            y1: cy - 4,
            x2: xMax,
            y2: cy + 4,
            stroke: "var(--ch2)",
            "stroke-width": 1.4,
          })
        );
      }
      if (Math.abs(x75 - x25) > 1.5) {
        parts.push(
          svgEl("line", {
            x1: x25,
            y1: cy,
            x2: x75,
            y2: cy,
            stroke: "var(--ch2)",
            "stroke-width": 4.5,
            "stroke-linecap": "round",
          })
        );
      }

      const spdTxt = row.speedup_throughput
        ? " (" + fmtSpeedup(row.speedup_throughput) + ")"
        : "";
      parts.push(
        svgEl(
          "text",
          {
            x: Math.max(xEnd, xMax) + 8,
            y: cy + 4,
            fill: row.is_stdlib ? "var(--text-muted)" : "var(--text)",
            "font-size": 11.5,
            "font-weight": row.is_stdlib ? 400 : 600,
            "font-family": "var(--font-mono)",
          },
          fmtRate(st.median) + " msgs/s" + spdTxt
        )
      );
    });

    svg.innerHTML = parts.join("");

    const capEl = document.getElementById("topoCaption");
    if (capEl) {
      const platMeta = DATA.platforms[state.platform];
      const is2vCpuLinux =
        state.platform === "linux_x86_64" || state.platform === "linux_x86_64_xeon";
      const mpscNote =
        is2vCpuLinux &&
        (state.topoSuite === "queues-mpsc-64b" ||
          state.topoSuite === "queues-mpmc-64b" ||
          state.topoSuite === "packed-batches")
          ? state.platform === "linux_x86_64_xeon"
            ? " On this 2-vCPU (2 physical cores) Linux VM, 5- and 8-worker MPSC/MPMC runs oversubscribe CPU cores."
            : " On this 2-vCPU (1 core × 2 SMT) Linux VM, 5- and 8-worker MPSC/MPMC runs oversubscribe hardware threads."
          : "";
      capEl.textContent =
        "Captured on " +
        platMeta.label +
        " (" +
        platMeta.repeats +
        " repeats, >= 1.0 s steady-state worker loop)." +
        mpscNote;
    }
  }

  function renderSweep() {
    const entries = entriesFor(state.platform, "payload-sweep-spsc");
    const metricKey = state.sweepMetric;
    const focusSize = state.sweepSize;

    function findPoint(series, size) {
      return entries.find(
        (e) =>
          e.queue === series.queue &&
          e.mode === series.mode &&
          e.payload_size === size
      );
    }

    const pCopy = findPoint(SWEEP_SERIES[0], focusSize);
    const pBuf = findPoint(SWEEP_SERIES[1], focusSize);
    const pClaim = findPoint(SWEEP_SERIES[2], focusSize);
    const pMp = findPoint(SWEEP_SERIES[4], focusSize);

    function formatSweepVal(entry) {
      if (!entry) {
        return "—";
      }
      const val = mVal(entry, metricKey);
      if (metricKey === "messages_per_second") {
        return fmtRate(val) + " msgs/s";
      }
      if (metricKey === "gib_per_second") {
        return fmtGib(val, entry.is_logical_bandwidth);
      }
      return fmtNs(val);
    }

    renderMetricTiles("sweepMetrics", [
      {
        label: "put(bytes) / get()",
        value: formatSweepVal(pCopy),
        cls: "is-accent",
        note: fmtBytes(focusSize) + " · " + fmtSpeedup(pCopy && pCopy.speedup_throughput) + " vs. mp.Queue",
      },
      {
        label: "put(buf) / get_into(buf)",
        value: formatSweepVal(pBuf),
        note: "Reusable buffer · " + fmtGib(mVal(pBuf, "gib_per_second"), false),
      },
      {
        label: "claim_put / claim_get",
        value: formatSweepVal(pClaim),
        cls: "is-good",
        note: "Zero-copy 8 B header · " + fmtGib(mVal(pClaim, "gib_per_second"), true),
      },
      {
        label: "mp.Queue Baseline",
        value: formatSweepVal(pMp),
        note: fmtBytes(focusSize) + " · " + fmtGib(mVal(pMp, "gib_per_second"), false),
      },
    ]);

    const svg = document.getElementById("sweepSvg");
    if (!svg) {
      return;
    }

    const W = 920;
    const H = 320;
    svg.setAttribute("viewBox", "0 0 " + W + " " + H);

    const padL = 74;
    const padR = 256;
    const padT = 26;
    const padB = 42;
    const plotW = W - padL - padR;
    const plotH = H - padT - padB;

    const allVals = [];
    SWEEP_SERIES.forEach((s) => {
      SWEEP_SIZES.forEach((sz) => {
        const pt = findPoint(s, sz);
        const v = mVal(pt, metricKey);
        if (v !== null && v > 0) {
          allVals.push(v);
        }
      });
    });

    const minExp = Math.floor(Math.log10(Math.min(...allVals)));
    const maxExp = Math.ceil(Math.log10(Math.max(...allVals)));

    function xForIndex(i) {
      return padL + (plotW * i) / (SWEEP_SIZES.length - 1);
    }

    function yForVal(v) {
      const lv = Math.log10(Math.max(1e-6, v));
      const frac = (lv - minExp) / (maxExp - minExp);
      return padT + plotH * (1 - frac);
    }

    const parts = [];

    // Highlight focused payload column
    const focusIdx = SWEEP_SIZES.indexOf(focusSize);
    if (focusIdx >= 0) {
      const fx = xForIndex(focusIdx);
      parts.push(
        svgEl("rect", {
          x: fx - 22,
          y: padT - 8,
          width: 44,
          height: plotH + 14,
          rx: 3,
          fill: "var(--accent-soft)",
          stroke: "var(--accent-border)",
          "stroke-width": 1,
        })
      );
    }

    // Horizontal log gridlines
    for (let exp = minExp; exp <= maxExp; exp += 1) {
      const gy = yForVal(Math.pow(10, exp));
      const lbl =
        metricKey === "messages_per_second"
          ? fmtRate(Math.pow(10, exp))
          : metricKey === "gib_per_second"
          ? Math.pow(10, exp).toString()
          : fmtNs(Math.pow(10, exp));
      parts.push(
        svgEl("line", {
          x1: padL,
          y1: gy,
          x2: W - padR,
          y2: gy,
          stroke: "var(--border)",
          "stroke-width": 1,
        })
      );
      parts.push(
        svgEl(
          "text",
          {
            x: padL - 8,
            y: gy + 4,
            "text-anchor": "end",
            fill: "var(--text-muted)",
            "font-size": 11,
            "font-family": "var(--font-mono)",
          },
          lbl
        )
      );
    }

    // X-axis stops
    SWEEP_SIZES.forEach((sz, i) => {
      const x = xForIndex(i);
      parts.push(
        svgEl("line", {
          x1: x,
          y1: padT,
          x2: x,
          y2: padT + plotH,
          stroke: "var(--border)",
          "stroke-dasharray": "2 3",
          "stroke-width": 1,
        })
      );
      parts.push(
        svgEl(
          "text",
          {
            x: x,
            y: H - 14,
            "text-anchor": "middle",
            fill: sz === focusSize ? "var(--accent)" : "var(--text-secondary)",
            "font-size": 12,
            "font-weight": sz === focusSize ? 600 : 500,
            "font-family": "var(--font-mono)",
          },
          fmtBytes(sz)
        )
      );
    });

    // Series polylines & markers
    const endLabels = [];
    SWEEP_SERIES.forEach((s) => {
      const coords = SWEEP_SIZES.map((sz, i) => {
        const pt = findPoint(s, sz);
        const v = mVal(pt, metricKey);
        return v !== null ? { x: xForIndex(i), y: yForVal(v), v: v, pt: pt } : null;
      }).filter(Boolean);

      if (coords.length < 2) {
        return;
      }

      const d = coords
        .map((c, idx) => (idx === 0 ? "M" : "L") + c.x.toFixed(1) + " " + c.y.toFixed(1))
        .join(" ");

      parts.push(
        svgEl("path", {
          d: d,
          fill: "none",
          stroke: s.color,
          "stroke-width": 2.3,
          ...(s.dash ? { "stroke-dasharray": s.dash } : {}),
        })
      );

      coords.forEach((c, idx) => {
        const isFocus = SWEEP_SIZES[idx] === focusSize;
        parts.push(
          svgEl("circle", {
            cx: c.x,
            cy: c.y,
            r: isFocus ? 5 : 3.5,
            fill: isFocus ? s.color : "var(--bg)",
            stroke: s.color,
            "stroke-width": 2,
          })
        );
      });

      const last = coords[coords.length - 1];
      endLabels.push({
        y: last.y,
        x: last.x + 8,
        color: s.color,
        text:
          s.key === "zero_copy_claim"
            ? "claim_put/get"
            : s.key === "bytes_copy"
            ? "put/get"
            : s.key === "reusable_buffer"
            ? "put/get_into"
            : s.key === "simple"
            ? "mp.SimpleQueue"
            : "mp.Queue",
        valText:
          metricKey === "messages_per_second"
            ? fmtRate(last.v)
            : metricKey === "gib_per_second"
            ? fmtGib(last.v, s.key === "zero_copy_claim")
            : fmtNs(last.v),
      });
    });

    // De-conflict right-hand end labels vertically
    endLabels.sort((a, b) => a.y - b.y);
    for (let i = 1; i < endLabels.length; i += 1) {
      if (endLabels[i].y - endLabels[i - 1].y < 15) {
        endLabels[i].y = endLabels[i - 1].y + 15;
      }
    }
    endLabels.forEach((lbl) => {
      parts.push(
        svgEl(
          "text",
          {
            x: lbl.x,
            y: lbl.y + 4,
            fill: lbl.color,
            "font-size": 11,
            "font-weight": 600,
            "font-family": "var(--font-mono)",
          },
          lbl.text + " · " + lbl.valText
        )
      );
    });

    svg.innerHTML = parts.join("");

    const capEl = document.getElementById("sweepCaption");
    if (capEl) {
      capEl.textContent =
        "Zero-copy claim_put()/claim_get() touches only the 8-byte slot sequence header; its GiB/s bandwidth is logical (nominal payload_size × msgs/s).";
    }
  }

  function renderLatency() {
    const entries = entriesFor(state.platform, state.latSuite);
    const isActive = state.latRegime === "active";
    const k50 = isActive ? "roundtrip_p50_us" : "parked_rtt_p50_us";
    const k99 = isActive ? "roundtrip_p99_us" : "parked_rtt_p99_us";
    const k999 = isActive ? "roundtrip_p999_us" : "parked_rtt_p999_us";

    const rows = entries
      .filter((e) => mVal(e, k50) !== null)
      .slice()
      .sort((a, b) => (mVal(a, k50) || 0) - (mVal(b, k50) || 0));

    const bestFast = rows.find((e) => !e.is_stdlib);
    const mpRef = rows.find((e) => e.queue === "multiprocessing.Queue");

    const fast50 = mVal(bestFast, k50);
    const fast99 = mVal(bestFast, k99);
    const mp50 = mVal(mpRef, k50);
    const mp99 = mVal(mpRef, k99);
    const ratio50 = fast50 && mp50 ? mp50 / fast50 : null;

    renderMetricTiles("latMetrics", [
      {
        label: "Fastest p50 (1P->1C)",
        value: fmtUs(fast50),
        cls: "is-accent",
        note: bestFast ? bestFast.short_queue : "",
      },
      {
        label: "Fastest p99",
        value: fmtUs(fast99),
        cls: "is-good",
        note: isActive ? "Hot spin path (p99)" : "Kernel wake tail (p99)",
      },
      {
        label: "mp.Queue p50 / p99",
        value: fmtUs(mp50) + " / " + fmtUs(mp99),
        note: "Two-process echo ping-pong",
      },
      {
        label: "p50 Latency Reduction",
        value: ratio50 ? fmtSpeedup(ratio50) + " lower" : "—",
        cls: "is-good",
        note: isActive ? "Zero syscalls on hot path" : "300 µs gap forces futex/ulock",
      },
    ]);

    const svg = document.getElementById("latSvg");
    if (svg) {
      const W = 920;
      const rowH = 44;
      const padTop = 26;
      const padBot = 36;
      const H = padTop + rows.length * rowH + padBot;
      svg.setAttribute("viewBox", "0 0 " + W + " " + H);

      const x0 = 248;
      const x1 = 690;

      const vals = [];
      rows.forEach((r) => {
        [k50, k99, k999].forEach((k) => {
          const v = mVal(r, k);
          if (v !== null && v > 0) {
            vals.push(v);
          }
        });
      });

      const minExp = Math.floor(Math.log10(Math.min(...vals)));
      const maxExp = Math.ceil(Math.log10(Math.max(...vals)));

      function xPos(v) {
        const lv = Math.log10(Math.max(1e-3, v));
        const frac = Math.max(0, Math.min(1, (lv - minExp) / (maxExp - minExp)));
        return x0 + (x1 - x0) * frac;
      }

      const parts = [];
      for (let exp = minExp; exp <= maxExp; exp += 1) {
        const gx = x0 + ((x1 - x0) * (exp - minExp)) / (maxExp - minExp);
        parts.push(
          svgEl("line", {
            x1: gx,
            y1: padTop - 6,
            x2: gx,
            y2: H - padBot + 4,
            stroke: "var(--border)",
            "stroke-width": 1,
          })
        );
        parts.push(
          svgEl(
            "text",
            {
              x: gx,
              y: H - 12,
              "text-anchor": "middle",
              fill: "var(--text-muted)",
              "font-size": 11,
              "font-family": "var(--font-mono)",
            },
            Math.pow(10, exp) + " µs"
          )
        );
      }

      rows.forEach((row, idx) => {
        const v50 = mVal(row, k50);
        const v99 = mVal(row, k99);
        const v999 = mVal(row, k999);
        if (v50 === null) {
          return;
        }
        const cy = padTop + idx * rowH + rowH / 2;
        const px50 = xPos(v50);
        const px99 = xPos(v99 || v50);
        const px999 = v999 ? xPos(v999) : px99;
        const color = row.is_stdlib ? "var(--bad)" : "var(--accent)";

        parts.push(
          svgEl(
            "text",
            {
              x: x0 - 10,
              y: cy + 4,
              "text-anchor": "end",
              fill: row.is_stdlib ? "var(--text-muted)" : "var(--text)",
              "font-size": 12,
              "font-weight": row.is_stdlib ? 400 : 500,
              "font-family": "var(--font-mono)",
            },
            row.short_queue
          )
        );

        // p50 -> p99.9 subtle extension
        if (px999 > px99 + 1) {
          parts.push(
            svgEl("line", {
              x1: px99,
              y1: cy,
              x2: px999,
              y2: cy,
              stroke: color,
              "stroke-opacity": 0.4,
              "stroke-dasharray": "3 2",
              "stroke-width": 2,
            })
          );
          parts.push(
            svgEl("line", {
              x1: px999,
              y1: cy - 5,
              x2: px999,
              y2: cy + 5,
              stroke: color,
              "stroke-opacity": 0.65,
              "stroke-width": 1.5,
            })
          );
        }

        // p50 -> p99 thick span
        parts.push(
          svgEl("line", {
            x1: px50,
            y1: cy,
            x2: px99,
            y2: cy,
            stroke: color,
            "stroke-width": 4.2,
            "stroke-linecap": "round",
          })
        );

        // p50 marker dot
        parts.push(
          svgEl("circle", {
            cx: px50,
            cy: cy,
            r: 5.5,
            fill: color,
          })
        );

        // p99 marker tick
        parts.push(
          svgEl("circle", {
            cx: px99,
            cy: cy,
            r: 3.5,
            fill: "var(--bg)",
            stroke: color,
            "stroke-width": 2,
          })
        );

        parts.push(
          svgEl(
            "text",
            {
              x: Math.max(px99, px999) + 10,
              y: cy + 4,
              fill: row.is_stdlib ? "var(--text-muted)" : "var(--text)",
              "font-size": 11.5,
              "font-weight": row.is_stdlib ? 400 : 600,
              "font-family": "var(--font-mono)",
            },
            fmtUs(v50) + " / " + fmtUs(v99)
          )
        );
      });

      svg.innerHTML = parts.join("");
    }

    // Precision Axis scale track
    const trackEl = document.getElementById("latScaleTrack");
    if (trackEl && fast50 && mp50) {
      const rawPct = (fast50 / mp50) * 100;
      const barPct = Math.max(1.5, Math.min(96, rawPct));
      trackEl.innerHTML =
        '<div class="scale-track-head">' +
        "<span>Precision Axis: Two-Process (1P &rarr; 1C) p50 Round-Trip Time vs. <code>mp.Queue</code></span>" +
        '<span class="mono">' +
        esc(
          (bestFast ? bestFast.short_queue : "fast") +
            " " +
            fmtUs(fast50) +
            " vs. " +
            fmtUs(mp50) +
            " (" +
            rawPct.toFixed(1) +
            "% of stdlib RTT)"
        ) +
        "</span>" +
        "</div>" +
        '<div class="scale-ruler">' +
        '<div class="scale-range-active" style="width: ' +
        barPct.toFixed(2) +
        '%"></div>' +
        "</div>" +
        '<div class="scale-tick-row">' +
        '<div class="scale-tick tick-start" style="left: 0%">0 &micro;s</div>' +
        '<div class="scale-tick" style="left: 50%">' +
        esc(fmtUs(mp50 / 2)) +
        "</div>" +
        '<div class="scale-tick tick-end" style="left: 100%">mp.Queue ' +
        esc(fmtUs(mp50)) +
        "</div>" +
        "</div>";
    }

    const capEl = document.getElementById("latCaption");
    if (capEl) {
      capEl.textContent = isActive
        ? "Active RTT: up to 100,000 back-to-back 1P -> 1C echo samples staying in the user-space spin path."
        : "Parked Wake RTT: 1P -> 1C ping-pong paced with 300 µs quiet gaps exceeding FAST_SPIN_ITERS, forcing OS kernel futex/ulock sleep-wake cycles.";
    }
  }

  function renderBuffers() {
    const queueGroup = document.getElementById("bufQueueGroup");
    if (queueGroup) {
      queueGroup.style.display = state.bufView === "packed" ? "none" : "flex";
    }

    let rows = [];
    if (state.bufView === "receive") {
      rows = entriesFor(state.platform, "get-into-64k").filter(
        (e) => e.queue === state.bufQueue
      );
    } else if (state.bufView === "send") {
      rows = entriesFor(state.platform, "put-from-64k").filter(
        (e) => e.queue === state.bufQueue
      );
    } else {
      rows = [
        ...entriesFor(state.platform, "batch-fixed-spsc-packed"),
        ...entriesFor(state.platform, "batch-spsc-packed"),
        ...entriesFor(state.platform, "batch-queue-mpsc-packed"),
      ];
    }

    const sorted = rows
      .slice()
      .sort(
        (a, b) =>
          (mVal(b, "messages_per_second") || 0) -
          (mVal(a, "messages_per_second") || 0)
      );

    const fastest = sorted[0];
    const extraCopy = sorted.find((e) => e.send_mode === "bytes_from_reusable");
    const stdlib64k = entriesFor(state.platform, "queues-spsc-64k").find(
      (e) => e.queue === "multiprocessing.Queue"
    );
    const stdlib64b = entriesFor(state.platform, "queues-spsc-64b").find(
      (e) => e.queue === "multiprocessing.Queue"
    );
    const refEntry = state.bufView === "packed" ? stdlib64b : stdlib64k;

    if (state.bufView === "packed") {
      const fSpsc = entriesFor(state.platform, "batch-fixed-spsc-packed")[0];
      const vSpsc = entriesFor(state.platform, "batch-spsc-packed")[0];
      const mpscQ = entriesFor(state.platform, "batch-queue-mpsc-packed")[0];
      renderMetricTiles("bufMetrics", [
        {
          label: "FixedSpscQueue Packed",
          value: fmtRate(mVal(fSpsc, "messages_per_second")) + " msgs/s",
          cls: "is-accent",
          note: fmtNs(mVal(fSpsc, "ns_per_message")) + " · " + fmtGib(mVal(fSpsc, "gib_per_second"), false),
        },
        {
          label: "SpscQueue Packed",
          value: fmtRate(mVal(vSpsc, "messages_per_second")) + " msgs/s",
          cls: "is-accent",
          note: fmtNs(mVal(vSpsc, "ns_per_message")) + " · " + fmtGib(mVal(vSpsc, "gib_per_second"), false),
        },
        {
          label: "Queue MPSC (4P->1C)",
          value: fmtRate(mVal(mpscQ, "messages_per_second")) + " msgs/s",
          note: fmtNs(mVal(mpscQ, "ns_per_message")) + " · " + fmtGib(mVal(mpscQ, "gib_per_second"), false),
        },
        {
          label: "Speedup vs. mp.Queue 64 B",
          value: fmtSpeedup(fSpsc && fSpsc.speedup_throughput),
          cls: "is-good",
          note: "Mirrored virtual-ring memcpy",
        },
      ]);
    } else {
      const directMode = sorted.find(
        (e) => e.receive_mode === "get_into" || e.send_mode === "buffer"
      );
      const claimMode = sorted.find((e) => e.is_logical_bandwidth);
      renderMetricTiles("bufMetrics", [
        {
          label: "Fastest Path (" + fastest.short_queue + ")",
          value: fmtGib(mVal(fastest, "gib_per_second"), fastest.is_logical_bandwidth),
          cls: "is-accent",
          note: fastest.api_label + " · " + fmtRate(mVal(fastest, "messages_per_second")) + " msgs/s",
        },
        {
          label: state.bufView === "receive" ? "get_into(bytearray)" : "put(bytearray)",
          value: fmtGib(mVal(directMode, "gib_per_second"), false),
          note: fmtRate(mVal(directMode, "messages_per_second")) + " msgs/s",
        },
        {
          label: state.bufView === "receive" ? "claim_get()" : "claim_put() / Extra Copy",
          value: claimMode
            ? fmtGib(mVal(claimMode, "gib_per_second"), true)
            : extraCopy
            ? fmtGib(mVal(extraCopy, "gib_per_second"), false)
            : "N/A (MPMC)",
          cls: claimMode ? "is-good" : extraCopy ? "is-warn" : "",
          note: claimMode
            ? fmtRate(mVal(claimMode, "messages_per_second")) + " msgs/s"
            : extraCopy
            ? "put(bytes(bytearray)) copy penalty"
            : "claim_put requires SPSC",
        },
        {
          label: "mp.Queue 64 KiB SPSC",
          value: fmtGib(mVal(refEntry, "gib_per_second"), false),
          note: fmtRate(mVal(refEntry, "messages_per_second")) + " msgs/s baseline",
        },
      ]);
    }

    const svg = document.getElementById("bufSvg");
    if (!svg) {
      return;
    }

    const metricKey = state.bufView === "packed" ? "messages_per_second" : "gib_per_second";
    const W = 920;
    const rowH = 44;
    const padTop = 26;
    const padBot = 36;
    const H = padTop + sorted.length * rowH + padBot;
    svg.setAttribute("viewBox", "0 0 " + W + " " + H);

    const x0 = 264;
    const x1 = 650;
    const maxVal = Math.max(...sorted.map((r) => mVal(r, metricKey) || 1));

    const parts = [];
    for (let i = 0; i <= 4; i += 1) {
      const v = (maxVal * 1.05 * i) / 4;
      const gx = x0 + ((x1 - x0) * i) / 4;
      parts.push(
        svgEl("line", {
          x1: gx,
          y1: padTop - 6,
          x2: gx,
          y2: H - padBot + 4,
          stroke: "var(--border)",
          "stroke-width": 1,
        })
      );
      parts.push(
        svgEl(
          "text",
          {
            x: gx,
            y: H - 12,
            "text-anchor": "middle",
            fill: "var(--text-muted)",
            "font-size": 11,
            "font-family": "var(--font-mono)",
          },
          state.bufView === "packed" ? fmtRate(v) : v.toFixed(1) + " GiB/s"
        )
      );
    }

    sorted.forEach((row, idx) => {
      const val = mVal(row, metricKey) || 0;
      const cy = padTop + idx * rowH + rowH / 2;
      const bw = Math.max(2, ((x1 - x0) * val) / (maxVal * 1.05));
      const color = row.is_logical_bandwidth
        ? "var(--good)"
        : row.send_mode === "bytes_from_reusable"
        ? "var(--warn)"
        : "var(--accent)";

      const label =
        state.bufView === "packed"
          ? row.short_queue + " (" + row.topology.toUpperCase() + ")"
          : row.api_label;

      parts.push(
        svgEl(
          "text",
          {
            x: x0 - 10,
            y: cy + 4,
            "text-anchor": "end",
            fill: "var(--text)",
            "font-size": 12,
            "font-weight": 500,
            "font-family": "var(--font-mono)",
          },
          label
        )
      );

      parts.push(
        svgEl("rect", {
          x: x0,
          y: cy - 10,
          width: bw,
          height: 20,
          rx: 2,
          fill: color,
          "fill-opacity": 0.86,
        })
      );

      const rightText =
        state.bufView === "packed"
          ? fmtRate(val) + " msgs/s (" + fmtGib(mVal(row, "gib_per_second"), false) + ")"
          : fmtGib(val, row.is_logical_bandwidth) +
            " · " +
            fmtRate(mVal(row, "messages_per_second")) +
            " msgs/s";

      parts.push(
        svgEl(
          "text",
          {
            x: x0 + bw + 8,
            y: cy + 4,
            fill: "var(--text)",
            "font-size": 11.5,
            "font-weight": 600,
            "font-family": "var(--font-mono)",
          },
          rightText
        )
      );
    });

    svg.innerHTML = parts.join("");

    const capEl = document.getElementById("bufCaption");
    if (capEl) {
      if (state.bufView === "send") {
        capEl.textContent =
          "Calling put(bytes(bytearray)) forces an extra 64 KiB heap copy in Python before entering the ring; passing bytearray or put_batch avoids it.";
      } else if (state.bufView === "receive") {
        capEl.textContent =
          "claim_get() exposes a read-only zero-copy memoryview onto the slot (GiB/s is logical payload rate); get_into() fills a reusable caller buffer with zero heap allocations.";
      } else {
        capEl.textContent =
          "Double-mapped virtual rings alias capacity × slot_size twice consecutively so wrapping batches finish in a single memcpy.";
      }
    }
  }

  function renderObjectsTorch() {
    let rows = [];
    let titleNote = "";

    if (state.objView === "dict") {
      rows = [
        ...entriesFor(state.platform, "queues-dict-spsc"),
        ...entriesFor(state.platform, "queues-dict-mpsc"),
      ];
      titleNote =
        "Structured Python dict objects (1P -> 1C SPSC and 4P -> 1C MPSC) on " +
        DATA.platforms[state.platform].short_label +
        ".";
    } else if (state.objView === "oob") {
      rows = entriesFor(state.platform, "queues-oob-1m");
      titleNote =
        "1 MiB PEP 574 PickleBuffer payloads (1P -> 1C SPSC) on " +
        DATA.platforms[state.platform].short_label +
        ". ObjectQueue frames out-of-band buffers directly in shared memory.";
    } else {
      rows = DATA.entries.filter((e) => e.suite === "torch-macos");
      titleNote =
        "Single-run Apple M4 Pro benchmarks with torch 2.15.0 (file_system sharing strategy, spawn workers). In 'shared' rows, tensor bytes stay in PyTorch shared memory so GiB/s is logical.";
    }

    const subEl = document.getElementById("objCardSubtitle");
    if (subEl) {
      subEl.textContent = titleNote;
    }

    const fastRows = rows.filter((e) => !e.is_stdlib);
    const bestSpd = fastRows.reduce(
      (mx, e) => (e.speedup_throughput && e.speedup_throughput > mx ? e.speedup_throughput : mx),
      0
    );
    const bestRtt = fastRows.reduce(
      (mx, e) => (e.speedup_active_rtt && e.speedup_active_rtt > mx ? e.speedup_active_rtt : mx),
      0
    );
    const topFast = fastRows
      .slice()
      .sort(
        (a, b) =>
          (mVal(b, "messages_per_second") || 0) -
          (mVal(a, "messages_per_second") || 0)
      )[0];

    renderMetricTiles("objMetrics", [
      {
        label: "Top Speedup vs. Stdlib",
        value: fmtSpeedup(bestSpd),
        cls: "is-good",
        note: state.objView === "torch" ? "batch_dict 64 B MPSC (auto)" : "Median throughput ratio",
      },
      {
        label: "Best Active RTT Gain",
        value: fmtSpeedup(bestRtt) + " lower",
        cls: "is-accent",
        note: "Two-process 1P -> 1C echo RTT p50",
      },
      {
        label: "Peak Throughput",
        value: fmtRate(mVal(topFast, "messages_per_second")) + " msgs/s",
        cls: "is-accent",
        note: topFast ? topFast.short_queue + " (" + topFast.workload_label + ")" : "",
      },
      {
        label: "Capture Scope",
        value:
          state.objView === "torch"
            ? "M4 Pro · torch 2.15.0"
            : DATA.platforms[state.platform].short_label,
        note:
          state.objView === "torch"
            ? "Single run >= 1.0 s"
            : DATA.platforms[state.platform].repeats + " repeats median (± IQR)",
      },
    ]);

    const svg = document.getElementById("objSvg");
    if (!svg) {
      return;
    }

    const W = 920;
    const rowH = 38;
    const padTop = 24;
    const padBot = 36;
    const H = padTop + rows.length * rowH + padBot;
    svg.setAttribute("viewBox", "0 0 " + W + " " + H);

    const x0 = 322;
    const x1 = 668;
    const maxMps = Math.max(...rows.map((r) => mVal(r, "messages_per_second") || 1));
    const minMps = Math.min(...rows.map((r) => Math.max(1, mVal(r, "messages_per_second") || 1)));
    const logMin = Math.floor(Math.log10(Math.max(100, minMps * 0.6)));
    const logMax = Math.ceil(Math.log10(maxMps * 1.15));

    function xPos(v) {
      const lv = Math.log10(Math.max(1, v));
      const frac = Math.max(0, Math.min(1, (lv - logMin) / (logMax - logMin)));
      return x0 + (x1 - x0) * frac;
    }

    const parts = [];
    for (let exp = logMin; exp <= logMax; exp += 1) {
      const gx = x0 + ((x1 - x0) * (exp - logMin)) / (logMax - logMin);
      parts.push(
        svgEl("line", {
          x1: gx,
          y1: padTop - 6,
          x2: gx,
          y2: H - padBot + 4,
          stroke: "var(--border)",
          "stroke-width": 1,
        })
      );
      parts.push(
        svgEl(
          "text",
          {
            x: gx,
            y: H - 12,
            "text-anchor": "middle",
            fill: "var(--text-muted)",
            "font-size": 11,
            "font-family": "var(--font-mono)",
          },
          fmtRate(Math.pow(10, exp))
        )
      );
    }

    rows.forEach((row, idx) => {
      const mps = mVal(row, "messages_per_second") || 0;
      const rtt = mVal(row, "roundtrip_p50_us");
      const cy = padTop + idx * rowH + rowH / 2;
      const xEnd = xPos(mps);
      const color = row.is_stdlib ? "var(--text-muted)" : "var(--accent)";

      let leftLabel = row.short_queue;
      if (state.objView === "dict") {
        leftLabel = (row.topology || "").toUpperCase() + " · " + row.short_queue;
      } else if (state.objView === "torch") {
        leftLabel =
          row.workload +
          " " +
          fmtBytes(row.payload_size) +
          " · " +
          row.short_queue.replace("TorchQueue", "TQ").replace("torch.multiprocessing.Queue", "torch.mp.Queue");
      }

      parts.push(
        svgEl(
          "text",
          {
            x: x0 - 10,
            y: cy + 4,
            "text-anchor": "end",
            fill: row.is_stdlib ? "var(--text-muted)" : "var(--text)",
            "font-size": 11.5,
            "font-weight": row.is_stdlib ? 400 : 500,
            "font-family": "var(--font-mono)",
          },
          leftLabel
        )
      );

      parts.push(
        svgEl("rect", {
          x: x0,
          y: cy - 9,
          width: Math.max(2, xEnd - x0),
          height: 18,
          rx: 2,
          fill: color,
          "fill-opacity": row.is_stdlib ? 0.52 : 0.86,
        })
      );

      const spdTxt =
        !row.is_stdlib && row.speedup_throughput
          ? " (" + fmtSpeedup(row.speedup_throughput) + ")"
          : "";
      const rightTxt =
        fmtRate(mps) + " msgs/s" + spdTxt + (rtt ? " · " + fmtUs(rtt) + " p50" : "");

      parts.push(
        svgEl(
          "text",
          {
            x: xEnd + 8,
            y: cy + 4,
            fill: row.is_stdlib ? "var(--text-muted)" : "var(--text)",
            "font-size": 11,
            "font-weight": row.is_stdlib ? 400 : 600,
            "font-family": "var(--font-mono)",
          },
          rightTxt
        )
      );
    });

    svg.innerHTML = parts.join("");

    const capEl = document.getElementById("objCaption");
    if (capEl) {
      capEl.textContent =
        state.objView === "torch"
          ? "TorchQueue uses ForkingPickler reductions ('shared' rows keep tensor storage in PyTorch shm — GiB/s is logical) or frames unshared CPU tensors via PEP 574 PickleBuffer ('inline'/'auto')."
          : "Log₁₀ throughput scale. Right labels include two-process 1P -> 1C active RTT p50.";
    }
  }

  function renderIdleCpu() {
    const rows = entriesFor(state.platform, "idle-cpu")
      .slice()
      .sort(
        (a, b) =>
          (mVal(a, "cpu_percent_of_one_core") || 0) -
          (mVal(b, "cpu_percent_of_one_core") || 0)
      );

    const svg = document.getElementById("idleSvg");
    if (!svg) {
      return;
    }

    const W = 920;
    const rowH = 34;
    const padTop = 20;
    const padBot = 32;
    const H = padTop + rows.length * rowH + padBot;
    svg.setAttribute("viewBox", "0 0 " + W + " " + H);

    const x0 = 264;
    const x1 = 720;
    const maxCpu = 0.5;

    const parts = [];
    [0, 0.1, 0.2, 0.3, 0.4, 0.5].forEach((tick) => {
      const gx = x0 + ((x1 - x0) * tick) / maxCpu;
      parts.push(
        svgEl("line", {
          x1: gx,
          y1: padTop - 4,
          x2: gx,
          y2: H - padBot + 4,
          stroke: "var(--border)",
          "stroke-width": 1,
        })
      );
      parts.push(
        svgEl(
          "text",
          {
            x: gx,
            y: H - 10,
            "text-anchor": "middle",
            fill: "var(--text-muted)",
            "font-size": 11,
            "font-family": "var(--font-mono)",
          },
          tick.toFixed(1) + "%"
        )
      );
    });

    rows.forEach((row, idx) => {
      const cpu = mVal(row, "cpu_percent_of_one_core") || 0;
      const cy = padTop + idx * rowH + rowH / 2;
      const bw = Math.max(2, ((x1 - x0) * cpu) / maxCpu);
      const color = row.is_stdlib ? "var(--good)" : "var(--warn)";

      parts.push(
        svgEl(
          "text",
          {
            x: x0 - 10,
            y: cy + 4,
            "text-anchor": "end",
            fill: "var(--text)",
            "font-size": 11.5,
            "font-family": "var(--font-mono)",
          },
          row.short_queue
        )
      );

      parts.push(
        svgEl("rect", {
          x: x0,
          y: cy - 8,
          width: bw,
          height: 16,
          rx: 2,
          fill: color,
          "fill-opacity": 0.85,
        })
      );

      parts.push(
        svgEl(
          "text",
          {
            x: x0 + bw + 8,
            y: cy + 4,
            fill: "var(--text)",
            "font-size": 11.5,
            "font-weight": 500,
            "font-family": "var(--font-mono)",
          },
          cpu.toFixed(2) + "% of 1 core"
        )
      );
    });

    svg.innerHTML = parts.join("");

    const capEl = document.getElementById("idleCaption");
    if (capEl) {
      capEl.textContent =
        "Measured on " +
        DATA.platforms[state.platform].short_label +
        " while blocked in get(timeout=0.5) over 3.0 s. The 5 ms Python SIGINT signal-check quantum keeps futex/ulock waiters at ~0.32–0.40% of one core.";
    }
  }

  function populateSuiteSelect() {
    const sel = document.getElementById("ledgerSuite");
    if (!sel) {
      return;
    }
    const opts = ['<option value="all">All Suites (' + Object.keys(DATA.suites).length + ")</option>"];
    Object.values(DATA.suites).forEach((s) => {
      opts.push('<option value="' + esc(s.id) + '">' + esc(s.title) + "</option>");
    });
    sel.innerHTML = opts.join("");
  }

  function sortValue(entry, col) {
    if (col === "speedup_throughput") {
      return entry.speedup_throughput ?? -1;
    }
    const v = mVal(entry, col);
    return v === null ? -1 : v;
  }

  function renderLedger() {
    const body = document.getElementById("ledgerBody");
    const badge = document.getElementById("ledgerCountBadge");
    const cmdNote = document.getElementById("ledgerCommandNote");
    if (!body) {
      return;
    }

    const q = state.ledgerSearch.trim().toLowerCase();
    const filtered = DATA.entries.filter((e) => {
      if (state.ledgerPlatform !== "all" && e.platform !== state.ledgerPlatform) {
        return false;
      }
      if (state.ledgerSuite !== "all" && e.suite !== state.ledgerSuite) {
        return false;
      }
      if (!q) {
        return true;
      }
      const hay = [
        e.suite,
        e.suite_title,
        e.workload_label,
        e.queue,
        e.api_label,
        e.platform_label,
      ]
        .join(" ")
        .toLowerCase();
      return hay.includes(q);
    });

    const col = state.ledgerSortCol;
    const mul = state.ledgerSortDir === "asc" ? 1 : -1;
    filtered.sort((a, b) => {
      const av = sortValue(a, col);
      const bv = sortValue(b, col);
      if (av === bv) {
        return a.id.localeCompare(b.id);
      }
      if (av < 0) return 1;
      if (bv < 0) return -1;
      return (av - bv) * mul;
    });

    if (badge) {
      badge.textContent = filtered.length + " rows";
    }

    if (filtered.length === 0) {
      body.innerHTML =
        '<tr><td colspan="9" class="empty-state">No benchmark rows match your current filter.</td></tr>';
    } else {
      body.innerHTML = filtered
        .map((e) => {
          const mpsSt = mStat(e, "messages_per_second");
          const cpuSt = mStat(e, "cpu_percent_of_one_core");
          const gib = mVal(e, "gib_per_second");
          const ns = mVal(e, "ns_per_message");
          const rt50 = mVal(e, "roundtrip_p50_us");
          const rt99 = mVal(e, "roundtrip_p99_us");
          const pk50 = mVal(e, "parked_rtt_p50_us");
          const pk99 = mVal(e, "parked_rtt_p99_us");

          const primaryRate = mpsSt
            ? '<span class="cell-primary">' +
              esc(fmtRate(mpsSt.median)) +
              " msgs/s</span>" +
              (e.repeats > 1 && mpsSt.iqr > 0
                ? '<span class="cell-sub">&plusmn; ' + esc(fmtRate(mpsSt.iqr)) + " IQR</span>"
                : '<span class="cell-sub">' + esc(e.repeats + (e.repeats === 1 ? " run" : " runs")) + "</span>")
            : cpuSt
            ? '<span class="cell-primary">' +
              esc(cpuSt.median.toFixed(3)) +
              "% core</span>" +
              '<span class="cell-sub">idle blocked</span>'
            : "—";

          const gibCell =
            gib !== null
              ? '<span class="mono">' +
                esc(fmtGib(gib, false)) +
                "</span>" +
                (e.is_logical_bandwidth
                  ? '<span class="cell-sub">logical</span>'
                  : "")
              : "—";

          const rtCell =
            rt50 !== null
              ? '<span class="mono">' +
                esc(fmtUs(rt50)) +
                "</span>" +
                '<span class="cell-sub">p99 ' +
                esc(fmtUs(rt99)) +
                " (1P&rarr;1C)</span>"
              : "—";

          const pkCell =
            pk50 !== null
              ? '<span class="mono">' +
                esc(fmtUs(pk50)) +
                "</span>" +
                '<span class="cell-sub">p99 ' +
                esc(fmtUs(pk99)) +
                "</span>"
              : "—";

          const spdCell =
            e.is_stdlib
              ? '<span class="badge">Baseline</span>'
              : e.speedup_throughput
              ? '<span class="badge badge-good">' +
                esc(fmtSpeedup(e.speedup_throughput)) +
                "</span>"
              : "—";

          const rowCls = e.is_stdlib ? "is-baseline" : "is-fast";

          return (
            '<tr class="' +
            rowCls +
            '">' +
            "<td>" +
            '<span class="cell-primary">' +
            esc(e.workload_label) +
            "</span>" +
            '<span class="cell-sub">' +
            esc(e.suite) +
            "</span>" +
            "</td>" +
            '<td class="mono">' +
            esc(e.platform_label) +
            "</td>" +
            "<td>" +
            '<span class="cell-primary">' +
            esc(e.short_queue) +
            "</span>" +
            '<span class="cell-sub">' +
            esc(e.api_label !== e.short_queue ? e.api_label : e.payload_kind || "bytes") +
            "</span>" +
            "</td>" +
            '<td class="num">' +
            primaryRate +
            "</td>" +
            '<td class="num">' +
            gibCell +
            "</td>" +
            '<td class="num mono">' +
            esc(fmtNs(ns)) +
            "</td>" +
            '<td class="num">' +
            rtCell +
            "</td>" +
            '<td class="num">' +
            pkCell +
            "</td>" +
            '<td class="num">' +
            spdCell +
            "</td>" +
            "</tr>"
          );
        })
        .join("");
    }

    if (cmdNote) {
      if (state.ledgerSuite !== "all" && DATA.suites[state.ledgerSuite]) {
        const s = DATA.suites[state.ledgerSuite];
        const cmd =
          s.commands[state.ledgerPlatform] ||
          s.commands.macos_arm64 ||
          s.commands.linux_x86_64 ||
          s.commands.linux_x86_64_xeon ||
          "";
        cmdNote.innerHTML = "Reproduce command: <code>" + esc(cmd) + "</code>";
      } else {
        cmdNote.textContent =
          "Tip: select a specific suite above to see its exact benchmark reproduction command. Active/Parked RTT columns reflect 1P -> 1C ping-pong latency.";
      }
    }

    document.querySelectorAll(".sort-btn").forEach((btn) => {
      const colName = btn.getAttribute("data-sort-col");
      const baseLabel = btn.textContent.replace(/\s*[▴▾]$/, "");
      const isCur = colName === state.ledgerSortCol;
      btn.classList.toggle("is-sorted", isCur);
      btn.textContent =
        baseLabel + (isCur ? (state.ledgerSortDir === "asc" ? " ▴" : " ▾") : "");
    });
  }

  function renderAll() {
    renderHeroAndTldr();
    renderTopo();
    renderSweep();
    renderLatency();
    renderBuffers();
    renderObjectsTorch();
    renderIdleCpu();
    renderLedger();
  }

  function bindControls() {
    document.querySelectorAll("[data-global-platform]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.platform = btn.getAttribute("data-global-platform");
        state.ledgerPlatform = state.platform;
        const platSelect = document.getElementById("ledgerPlatform");
        if (platSelect) {
          platSelect.value = state.platform;
        }
        syncActiveButtons("data-global-platform", state.platform);
        renderAll();
      });
    });

    document.querySelectorAll("[data-topo-suite]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.topoSuite = btn.getAttribute("data-topo-suite");
        syncActiveButtons("data-topo-suite", state.topoSuite);
        renderTopo();
      });
    });

    document.querySelectorAll("[data-topo-scale]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.topoScale = btn.getAttribute("data-topo-scale");
        syncActiveButtons("data-topo-scale", state.topoScale);
        renderTopo();
      });
    });

    document.querySelectorAll("[data-sweep-metric]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.sweepMetric = btn.getAttribute("data-sweep-metric");
        syncActiveButtons("data-sweep-metric", state.sweepMetric);
        renderSweep();
      });
    });

    document.querySelectorAll("[data-sweep-size]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.sweepSize = Number(btn.getAttribute("data-sweep-size"));
        syncActiveButtons("data-sweep-size", state.sweepSize);
        renderSweep();
      });
    });

    document.querySelectorAll("[data-lat-regime]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.latRegime = btn.getAttribute("data-lat-regime");
        syncActiveButtons("data-lat-regime", state.latRegime);
        renderLatency();
      });
    });

    document.querySelectorAll("[data-lat-suite]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.latSuite = btn.getAttribute("data-lat-suite");
        syncActiveButtons("data-lat-suite", state.latSuite);
        renderLatency();
      });
    });

    document.querySelectorAll("[data-buf-view]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.bufView = btn.getAttribute("data-buf-view");
        syncActiveButtons("data-buf-view", state.bufView);
        renderBuffers();
      });
    });

    document.querySelectorAll("[data-buf-queue]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.bufQueue = btn.getAttribute("data-buf-queue");
        syncActiveButtons("data-buf-queue", state.bufQueue);
        renderBuffers();
      });
    });

    document.querySelectorAll("[data-obj-view]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.objView = btn.getAttribute("data-obj-view");
        syncActiveButtons("data-obj-view", state.objView);
        renderObjectsTorch();
      });
    });

    const platSel = document.getElementById("ledgerPlatform");
    if (platSel) {
      platSel.addEventListener("change", () => {
        state.ledgerPlatform = platSel.value;
        renderLedger();
      });
    }

    const suiteSel = document.getElementById("ledgerSuite");
    if (suiteSel) {
      suiteSel.addEventListener("change", () => {
        state.ledgerSuite = suiteSel.value;
        renderLedger();
      });
    }

    const searchInput = document.getElementById("ledgerSearch");
    if (searchInput) {
      searchInput.addEventListener("input", () => {
        state.ledgerSearch = searchInput.value;
        renderLedger();
      });
    }

    document.querySelectorAll(".sort-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        const col = btn.getAttribute("data-sort-col");
        if (state.ledgerSortCol === col) {
          state.ledgerSortDir = state.ledgerSortDir === "desc" ? "asc" : "desc";
        } else {
          state.ledgerSortCol = col;
          state.ledgerSortDir =
            col === "ns_per_message" ||
            col === "roundtrip_p50_us" ||
            col === "parked_rtt_p50_us"
              ? "asc"
              : "desc";
        }
        renderLedger();
      });
    });
  }

  function init() {
    const params = new URLSearchParams(window.location.search);
    const platParam = params.get("platform");
    if (platParam === "linux" || platParam === "linux_x86_64") {
      state.platform = "linux_x86_64";
      state.ledgerPlatform = "linux_x86_64";
    } else if (platParam === "xeon" || platParam === "linux_x86_64_xeon") {
      state.platform = "linux_x86_64_xeon";
      state.ledgerPlatform = "linux_x86_64_xeon";
    }
    populateSuiteSelect();
    const platSel = document.getElementById("ledgerPlatform");
    if (platSel) {
      platSel.value = state.ledgerPlatform;
    }
    syncActiveButtons("data-global-platform", state.platform);
    bindControls();
    requestAnimationFrame(() => renderAll());
    if (document.fonts && document.fonts.ready) {
      document.fonts.ready.then(() => requestAnimationFrame(() => renderAll()));
    }
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", init);
  } else {
    init();
  }
})();
