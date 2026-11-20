"""Static site & benchmark data builder for the fast-multiprocessing companion site."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import html
import json
from pathlib import Path
import shutil
import sys
import tomllib
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
SITE_ROOT = Path(__file__).resolve().parent
RESULTS_DIR = REPO_ROOT / "benchmarks" / "results"
LINUX_RESULTS_DIR = RESULTS_DIR / "linux-x86_64"
LINUX_XEON_RESULTS_DIR = RESULTS_DIR / "linux-x86_64-xeon"
TORCH_DATA_PATH = SITE_ROOT / "data" / "torch_release_macos.json"

PLATFORM_CONFIG: tuple[tuple[str, Path, dict[str, Any]], ...] = (
    (
        "macos_arm64",
        RESULTS_DIR,
        {
            "label": "Apple M4 Pro · macOS arm64",
            "short_label": "macOS arm64 (M4 Pro)",
            "cpu_detail": "14 logical CPUs · unpinned P-core scheduling",
        },
    ),
    (
        "linux_x86_64",
        LINUX_RESULTS_DIR,
        {
            "label": "AMD EPYC 7763 · Linux x86-64",
            "short_label": "Linux x86-64 (EPYC 7763)",
            "cpu_detail": "2 vCPUs (1 physical core × 2 SMT threads) · /dev/shm tmpfs",
        },
    ),
    (
        "linux_x86_64_xeon",
        LINUX_XEON_RESULTS_DIR,
        {
            "label": "Intel Xeon 8481C · Linux x86-64",
            "short_label": "Linux x86-64 (Xeon 8481C)",
            "cpu_detail": "2 vCPUs (2 physical cores × 1 thread/core) · /dev/shm tmpfs",
        },
    ),
)

SUITE_TITLES: dict[str, tuple[str, str]] = {
    "queues-spsc-64b": ("64 B SPSC (1P -> 1C)", "queues"),
    "queues-mpsc-64b": ("64 B MPSC (4P -> 1C)", "queues"),
    "queues-mpmc-64b": ("64 B MPMC (4P -> 4C)", "queues"),
    "queues-spsc-64k": ("64 KiB SPSC (1P -> 1C)", "queues"),
    "queues-dict-spsc": ("Python dict SPSC (1P -> 1C)", "objects"),
    "queues-dict-mpsc": ("Python dict MPSC (4P -> 1C)", "objects"),
    "queues-oob-1m": ("1 MiB PEP 574 PickleBuffer SPSC", "objects"),
    "payload-sweep-spsc": ("SPSC Payload Sweep (64 B -> 1 MiB)", "sweep"),
    "batch-fixed-spsc-packed": ("Packed Batch SPSC (FixedSpscQueue)", "batch"),
    "batch-spsc-packed": ("Packed Batch SPSC (SpscQueue)", "batch"),
    "batch-queue-mpsc-packed": ("Packed Batch MPSC (Queue, 4P -> 1C)", "batch"),
    "get-into-64k": ("64 KiB Receive Modes (get / get_into / claim_get)", "buffers"),
    "put-from-64k": ("64 KiB Send Modes (put / put_batch / claim_put)", "buffers"),
    "idle-cpu": ("Blocked Consumer Idle CPU", "idle"),
    "torch-macos": ("PyTorch Tensors & DataLoader (Apple M4 Pro)", "torch"),
}

RECEIVE_MODE_LABELS: dict[str, str] = {
    "bytes": "get() -> bytes",
    "get_into": "get_into(bytearray)",
    "get_into_memoryview": "get_into(memoryview)",
    "claim_get": "claim_get() zero-copy",
}

SEND_MODE_LABELS: dict[str, str] = {
    "bytes": "put(bytes)",
    "bytes_from_reusable": "put(bytes(bytearray)) [extra copy]",
    "buffer": "put(bytearray)",
    "claim_put": "claim_put(65536) zero-copy",
    "put_batch_buffer": "put_batch(bytearray, 64)",
    "put_batch_bytes": "put_batch(bytes, 64)",
    "put_many_repeated": "put_many([bytes] * 64)",
}

SWEEP_MODE_LABELS: dict[str, str] = {
    "bytes_copy": "put(bytes) / get()",
    "reusable_buffer": "put(buf) / get_into(buf)",
    "zero_copy_claim": "claim_put() / claim_get() zero-copy",
}

SITE_SECTIONS: tuple[dict[str, str], ...] = (
    {"id": "benchmarks", "label": "Benchmarks", "href": "{asset_prefix}benchmarks/"},
)


@dataclass(frozen=True)
class SuiteCapture:
    suite_id: str
    platform_key: str
    doc: dict[str, Any]


def read_cargo_version() -> str:
    cargo = tomllib.loads((REPO_ROOT / "Cargo.toml").read_text(encoding="utf-8"))
    return str(cargo["package"]["version"])


def fmt_payload_bytes(nbytes: int | None) -> str:
    if nbytes is None:
        return "—"
    if nbytes >= 1024 * 1024 and nbytes % (1024 * 1024) == 0:
        return f"{nbytes // (1024 * 1024)} MiB"
    if nbytes >= 1024 and nbytes % 1024 == 0:
        return f"{nbytes // 1024} KiB"
    return f"{nbytes} B"


def _metric_median(metrics: dict[str, Any], name: str) -> float | None:
    block = metrics.get(name)
    if not isinstance(block, dict):
        return None
    val = block.get("median")
    return float(val) if isinstance(val, (int, float)) else None


def _short_queue_name(queue: str) -> str:
    return queue.removeprefix("fast_multiprocessing.")


def _load_release_captures(version: str) -> list[SuiteCapture]:
    prefix = f"release-{version}-"
    captures: list[SuiteCapture] = []
    for platform_key, folder, _meta in PLATFORM_CONFIG:
        if not folder.is_dir():
            raise FileNotFoundError(f"missing benchmark results directory: {folder}")
        files = sorted(folder.glob(f"{prefix}*.json"))
        if not files:
            raise FileNotFoundError(f"no {prefix}*.json benchmark files in {folder}")
        for path in files:
            suite_id = path.stem.removeprefix(prefix)
            doc = json.loads(path.read_text(encoding="utf-8"))
            captures.append(SuiteCapture(suite_id=suite_id, platform_key=platform_key, doc=doc))
    return captures


def _scalar_metric(value: float | None) -> dict[str, float] | None:
    if value is None:
        return None
    return {
        "median": value,
        "iqr": 0.0,
        "q25": value,
        "q75": value,
        "min": value,
        "max": value,
        "mean": value,
    }


def _normalize_entry(
    capture: SuiteCapture,
    raw_entry: dict[str, Any],
    idx: int,
    platform_label: str,
) -> dict[str, Any]:
    suite_id = capture.suite_id
    suite_title, category = SUITE_TITLES.get(suite_id, (suite_id, "other"))
    queue = str(raw_entry["queue"])
    is_stdlib = queue.startswith("multiprocessing.")
    metrics = raw_entry.get("metrics", {})
    payload_size = raw_entry.get("payload_size")
    payload_kind = raw_entry.get("payload_kind")
    topology = raw_entry.get("topology")
    mode = raw_entry.get("mode")
    receive_mode = raw_entry.get("receive_mode")
    send_mode = raw_entry.get("send_mode")

    if suite_id in ("get-into-64k", "put-from-64k", "payload-sweep-spsc") and topology is None:
        topology = "spsc"
    if suite_id == "idle-cpu":
        topology = "idle"

    is_logical = False
    if suite_id == "payload-sweep-spsc":
        api_label = SWEEP_MODE_LABELS.get(str(mode), str(mode))
        is_logical = mode == "zero_copy_claim"
        workload_label = f"{fmt_payload_bytes(payload_size)} SPSC (1P -> 1C)"
    elif suite_id == "get-into-64k":
        api_label = RECEIVE_MODE_LABELS.get(str(receive_mode), str(receive_mode))
        is_logical = receive_mode == "claim_get"
        workload_label = f"64 KiB Receive ({_short_queue_name(queue)})"
    elif suite_id == "put-from-64k":
        api_label = SEND_MODE_LABELS.get(str(send_mode), str(send_mode))
        is_logical = send_mode == "claim_put"
        workload_label = f"64 KiB Send ({_short_queue_name(queue)})"
    elif suite_id.startswith("batch-"):
        batch_sz = raw_entry.get("batch_size")
        topo_lbl = "4P -> 1C MPSC" if topology == "mpsc" else "1P -> 1C SPSC"
        api_label = f"put_batch -> get_batch_into (batch={batch_sz})"
        workload_label = f"64 B Packed Batch {topo_lbl}"
    elif suite_id == "idle-cpu":
        api_label = "Blocked get(timeout=0.5)"
        workload_label = "Blocked consumer idle CPU (3.0 s)"
    else:
        topo_lbl = {
            "spsc": "1P -> 1C",
            "mpsc": "4P -> 1C",
            "mpmc": "4P -> 4C",
        }.get(str(topology), str(topology or ""))
        kind_lbl = ""
        if payload_kind == "dict":
            kind_lbl = "dict "
        elif payload_kind == "oob":
            kind_lbl = "PickleBuffer "
        api_label = _short_queue_name(queue)
        workload_label = f"{kind_lbl}{fmt_payload_bytes(payload_size)} {(topology or '').upper()} ({topo_lbl})".strip()

    return {
        "id": f"{capture.platform_key}:{suite_id}:{idx}",
        "suite": suite_id,
        "suite_title": suite_title,
        "category": category,
        "platform": capture.platform_key,
        "platform_label": platform_label,
        "queue": queue,
        "short_queue": _short_queue_name(queue),
        "is_stdlib": is_stdlib,
        "topology": topology,
        "workload": None,
        "workload_label": workload_label,
        "mode": mode,
        "receive_mode": receive_mode,
        "send_mode": send_mode,
        "api_label": api_label,
        "payload_kind": payload_kind or ("bytes" if payload_size else None),
        "payload_size": payload_size,
        "batch_size": raw_entry.get("batch_size"),
        "capacity": raw_entry.get("capacity"),
        "slot_size": raw_entry.get("slot_size"),
        "is_logical_bandwidth": is_logical,
        "repeats": int(raw_entry.get("repeats", capture.doc.get("repeats", 1))),
        "command": capture.doc.get("command", ""),
        "speedup_throughput": None,
        "speedup_active_rtt": None,
        "vs_bytes_ratio": None,
        "metrics": metrics,
    }


def _load_torch_entries() -> tuple[dict[str, Any], list[dict[str, Any]]]:
    doc = json.loads(TORCH_DATA_PATH.read_text(encoding="utf-8"))
    out: list[dict[str, Any]] = []
    for idx, row in enumerate(doc["entries"]):
        queue = str(row["queue"])
        is_stdlib = queue == "torch.multiprocessing.Queue"
        metrics: dict[str, Any] = {}
        for key in (
            "messages_per_second",
            "gib_per_second",
            "roundtrip_p50_us",
            "roundtrip_p99_us",
            "parked_rtt_p50_us",
            "parked_rtt_p99_us",
        ):
            val = row.get(key)
            if isinstance(val, (int, float)):
                metrics[key] = _scalar_metric(float(val))
        mps = row.get("messages_per_second")
        if isinstance(mps, (int, float)) and mps > 0:
            metrics["ns_per_message"] = _scalar_metric(1e9 / float(mps))

        mode = row.get("tensor_mode")
        api_label = "torch.mp.Queue" if is_stdlib else f"TorchQueue({mode})"
        out.append(
            {
                "id": f"macos_arm64:torch-macos:{idx}",
                "suite": "torch-macos",
                "suite_title": SUITE_TITLES["torch-macos"][0],
                "category": "torch",
                "platform": "macos_arm64",
                "platform_label": "macOS arm64",
                "queue": queue,
                "short_queue": _short_queue_name(queue),
                "is_stdlib": is_stdlib,
                "topology": row["topology"],
                "workload": row["workload"],
                "workload_label": row["workload_label"],
                "mode": mode,
                "receive_mode": None,
                "send_mode": None,
                "api_label": api_label,
                "payload_kind": "torch_tensor",
                "payload_size": row["payload_size"],
                "batch_size": None,
                "capacity": None,
                "slot_size": None,
                "is_logical_bandwidth": bool(row.get("is_logical_bandwidth", False)),
                "repeats": 1,
                "command": doc["command"],
                "speedup_throughput": None,
                "speedup_active_rtt": None,
                "vs_bytes_ratio": None,
                "speedup_label": row.get("speedup_label"),
                "metrics": metrics,
            }
        )
    return doc, out


def _annotate_speedups(entries: list[dict[str, Any]]) -> None:
    # Reference baselines indexed by (platform, suite, extra_key)
    mp_baselines: dict[tuple[str, str, Any], dict[str, float | None]] = {}
    same_queue_bytes: dict[tuple[str, str, str], float] = {}

    for entry in entries:
        plat = entry["platform"]
        suite = entry["suite"]
        mps = _metric_median(entry["metrics"], "messages_per_second")
        rt = _metric_median(entry["metrics"], "roundtrip_p50_us")

        if suite == "payload-sweep-spsc" and entry["queue"] == "multiprocessing.Queue":
            mp_baselines[(plat, suite, entry["payload_size"])] = {"mps": mps, "rt": rt}
        elif suite == "torch-macos" and entry["queue"] == "torch.multiprocessing.Queue":
            mp_baselines[(plat, suite, (entry["workload"], entry["payload_size"]))] = {"mps": mps, "rt": rt}
        elif entry["queue"] == "multiprocessing.Queue":
            mp_baselines[(plat, suite, None)] = {"mps": mps, "rt": rt}

        if suite == "get-into-64k" and entry["receive_mode"] == "bytes" and mps:
            same_queue_bytes[(plat, suite, entry["queue"])] = mps
        if suite == "put-from-64k" and entry["send_mode"] == "bytes" and mps:
            same_queue_bytes[(plat, suite, entry["queue"])] = mps

    for entry in entries:
        plat = entry["platform"]
        suite = entry["suite"]
        mps = _metric_median(entry["metrics"], "messages_per_second")
        rt = _metric_median(entry["metrics"], "roundtrip_p50_us")

        if suite == "payload-sweep-spsc":
            base = mp_baselines.get((plat, suite, entry["payload_size"]))
        elif suite == "torch-macos":
            base = mp_baselines.get((plat, suite, (entry["workload"], entry["payload_size"])))
        elif suite in ("batch-fixed-spsc-packed", "batch-spsc-packed"):
            base = mp_baselines.get((plat, "queues-spsc-64b", None))
        elif suite == "batch-queue-mpsc-packed":
            base = mp_baselines.get((plat, "queues-mpsc-64b", None))
        elif suite in ("get-into-64k", "put-from-64k"):
            base = mp_baselines.get((plat, "queues-spsc-64k", None))
        else:
            base = mp_baselines.get((plat, suite, None))

        if base:
            base_mps = base.get("mps")
            base_rt = base.get("rt")
            if mps and base_mps:
                entry["speedup_throughput"] = mps / base_mps
            if rt and base_rt:
                entry["speedup_active_rtt"] = base_rt / rt

        if suite in ("get-into-64k", "put-from-64k"):
            ref = same_queue_bytes.get((plat, suite, entry["queue"]))
            if mps and ref:
                entry["vs_bytes_ratio"] = mps / ref


def build_benchmark_dataset(version: str) -> dict[str, Any]:
    captures = _load_release_captures(version)
    platforms: dict[str, Any] = {}
    suites: dict[str, Any] = {}
    entries: list[dict[str, Any]] = []

    meta_by_key = {key: meta for key, _dir, meta in PLATFORM_CONFIG}
    for cap in captures:
        if cap.platform_key not in platforms:
            cfg = meta_by_key[cap.platform_key]
            platforms[cap.platform_key] = {
                "label": cfg["label"],
                "short_label": cfg["short_label"],
                "cpu_brand": cap.doc.get("cpu_brand", ""),
                "cpu_detail": cfg["cpu_detail"],
                "os_kernel": cap.doc.get("os_kernel", ""),
                "machine": cap.doc.get("machine", ""),
                "python": cap.doc.get("python", ""),
                "repeats": int(cap.doc.get("repeats", 1)),
            }

        suite_title, category = SUITE_TITLES.get(cap.suite_id, (cap.suite_id, "other"))
        suite_info = suites.setdefault(
            cap.suite_id,
            {
                "id": cap.suite_id,
                "title": suite_title,
                "category": category,
                "commands": {},
            },
        )
        suite_info["commands"][cap.platform_key] = cap.doc.get("command", "")

        short_plat = "macOS arm64" if cap.platform_key == "macos_arm64" else "Linux x86-64"
        for idx, raw_entry in enumerate(cap.doc.get("summary", [])):
            entries.append(_normalize_entry(cap, raw_entry, idx, short_plat))

    torch_doc, torch_entries = _load_torch_entries()
    suites["torch-macos"] = {
        "id": "torch-macos",
        "title": SUITE_TITLES["torch-macos"][0],
        "category": "torch",
        "commands": {"macos_arm64": torch_doc["command"]},
        "meta": {
            "torch_version": torch_doc["torch_version"],
            "sharing_strategy": torch_doc["sharing_strategy"],
            "single_run": torch_doc["single_run"],
        },
    }
    entries.extend(torch_entries)
    _annotate_speedups(entries)

    return {
        "version": version,
        "generated_by": "site/build.py",
        "platforms": platforms,
        "suites": suites,
        "entries": entries,
    }


def _render_nav_links(active_id: str, asset_prefix: str) -> str:
    parts: list[str] = []
    for section in SITE_SECTIONS:
        href = section["href"].format(asset_prefix=asset_prefix)
        cls = "nav-link active" if section["id"] == active_id else "nav-link"
        aria = ' aria-current="page"' if section["id"] == active_id else ""
        parts.append(
            f'<a class="{cls}" href="{html.escape(href)}"{aria}>{html.escape(section["label"])}</a>'
        )
    return "\n        ".join(parts)


def render_page(
    *,
    template_name: str,
    active_id: str,
    asset_prefix: str,
    page_title: str,
    page_description: str,
    version: str,
    extra_head: str = "",
    body_scripts: str = "",
) -> str:
    base_tmpl = (SITE_ROOT / "templates" / "base.html").read_text(encoding="utf-8")
    page_tmpl = (SITE_ROOT / "templates" / template_name).read_text(encoding="utf-8")
    main_content = page_tmpl.replace("{version}", html.escape(version))
    nav_links = _render_nav_links(active_id, asset_prefix)
    return base_tmpl.format(
        page_title=html.escape(page_title),
        page_description=html.escape(page_description),
        asset_prefix=asset_prefix,
        version=html.escape(version),
        extra_head=extra_head,
        nav_links=nav_links,
        main_content=main_content,
        body_scripts=body_scripts,
    )


def render_root_redirect(version: str) -> str:
    extra_head = (
        '  <meta http-equiv="refresh" content="0; url=./benchmarks/">\n'
        '  <link rel="canonical" href="./benchmarks/">'
    )
    body_scripts = (
        "  <script>\n"
        '    window.location.replace("./benchmarks/" + window.location.search + window.location.hash);\n'
        "  </script>"
    )
    base_tmpl = (SITE_ROOT / "templates" / "base.html").read_text(encoding="utf-8")
    main_content = (
        '<div class="hero">\n'
        f'  <p class="eyebrow">fast-multiprocessing &middot; v{html.escape(version)}</p>\n'
        "  <h1>Companion Documentation &amp; Benchmarks</h1>\n"
        '  <p class="subtitle">\n'
        '    Redirecting to the <a href="./benchmarks/">Benchmarks</a> report.\n'
        "  </p>\n"
        '  <div class="card">\n'
        "    <h3>Available Sections</h3>\n"
        '    <p class="card-subtitle">Select a destination if your browser does not redirect automatically:</p>\n'
        '    <div class="jump-strip">\n'
        '      <a class="jump-link" href="./benchmarks/"><span class="mono">&sect;</span> Benchmarks &amp; Telemetry</a>\n'
        "    </div>\n"
        "  </div>\n"
        "</div>"
    )
    return base_tmpl.format(
        page_title=f"fast-multiprocessing v{html.escape(version)}",
        page_description="Shared-memory Rust IPC queues for local Python processes — benchmarks and architecture telemetry.",
        asset_prefix="./",
        version=html.escape(version),
        extra_head=extra_head,
        nav_links=_render_nav_links("benchmarks", "./"),
        main_content=main_content,
        body_scripts=body_scripts,
    )


def build_site(out_dir: Path, *, verify: bool = False) -> None:
    version = read_cargo_version()
    dataset = build_benchmark_dataset(version)

    if out_dir.exists():
        shutil.rmtree(out_dir)
    assets_out = out_dir / "assets"
    benchmarks_out = out_dir / "benchmarks"
    assets_out.mkdir(parents=True, exist_ok=True)
    benchmarks_out.mkdir(parents=True, exist_ok=True)

    (out_dir / ".nojekyll").write_text("", encoding="utf-8")

    for filename in ("styles.css", "benchmarks.js", "favicon.svg"):
        shutil.copy2(SITE_ROOT / "assets" / filename, assets_out / filename)

    data_json = json.dumps(dataset, indent=2, sort_keys=True) + "\n"
    (assets_out / "benchmark-data.json").write_text(data_json, encoding="utf-8")

    compact_json = json.dumps(dataset, separators=(",", ":"), sort_keys=True)
    (assets_out / "benchmark-data.js").write_text(
        f"window.FMP_BENCHMARK_DATA = {compact_json};\n",
        encoding="utf-8",
    )

    benchmarks_html = render_page(
        template_name="benchmarks.html",
        active_id="benchmarks",
        asset_prefix="../",
        page_title=f"Benchmarks — fast-multiprocessing v{version}",
        page_description="Release throughput, active vs. parked wakeup latency, payload sweeps, and ObjectQueue/TorchQueue benchmarks for fast-multiprocessing.",
        version=version,
        body_scripts=(
            '  <script src="../assets/benchmark-data.js"></script>\n'
            '  <script src="../assets/benchmarks.js"></script>'
        ),
    )
    (benchmarks_out / "index.html").write_text(benchmarks_html, encoding="utf-8")
    (out_dir / "index.html").write_text(render_root_redirect(version), encoding="utf-8")

    print(
        f"Built site v{version} into {out_dir} "
        f"({len(dataset['suites'])} suites, {len(dataset['entries'])} benchmark rows)"
    )

    if verify:
        if str(SITE_ROOT) not in sys.path:
            sys.path.insert(0, str(SITE_ROOT))
        import verify_site

        verify_site.verify_dist(out_dir)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--out",
        type=Path,
        default=SITE_ROOT / "_dist",
        help="output directory for generated static files (default: site/_dist)",
    )
    parser.add_argument(
        "--verify",
        action="store_true",
        help="run DESIGN_SPEC.md, data, and link verification checks after building",
    )
    args = parser.parse_args()
    out_dir = args.out if args.out.is_absolute() else (REPO_ROOT / args.out).resolve()
    build_site(out_dir, verify=args.verify)


if __name__ == "__main__":
    main()
