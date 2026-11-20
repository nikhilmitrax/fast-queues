"""Automated verifier for generated site assets, benchmark data, and DESIGN_SPEC.md compliance."""

from __future__ import annotations

import argparse
from html.parser import HTMLParser
import json
from pathlib import Path
import re
import sys

SITE_ROOT = Path(__file__).resolve().parent

EXPECTED_FLEXOKI_TOKENS: dict[str, str] = {
    "--bg": "#FFFCF0",
    "--bg-subtle": "#F2F0E5",
    "--surface": "#FAF8EC",
    "--surface-elevated": "#FFFCF0",
    "--border": "#E6E4D9",
    "--border-strong": "#CECDC3",
    "--rule-heavy": "#100F0F",
    "--text": "#100F0F",
    "--text-secondary": "#343331",
    "--text-muted": "#6F6E69",
    "--accent": "#24837B",
    "--accent-soft": "rgba(36, 131, 123, 0.09)",
    "--accent-border": "rgba(36, 131, 123, 0.36)",
    "--good": "#66800B",
    "--good-soft": "rgba(102, 128, 11, 0.09)",
    "--good-border": "rgba(102, 128, 11, 0.34)",
    "--warn": "#BC5215",
    "--warn-soft": "rgba(188, 82, 21, 0.09)",
    "--warn-border": "rgba(188, 82, 21, 0.34)",
    "--bad": "#AF3029",
    "--bad-soft": "rgba(175, 48, 41, 0.09)",
    "--bad-border": "rgba(175, 48, 41, 0.34)",
    "--code-bg": "#F2F0E5",
    "--code-border": "#DAD8CE",
    "--code-text": "#100F0F",
    "--syn-kw": "#AF3029",
    "--syn-fn": "#205EA6",
    "--syn-ty": "#24837B",
    "--syn-cm": "#878580",
    "--syn-nu": "#BC5215",
    "--ch0": "#5E409D",
    "--ch1": "#205EA6",
    "--ch2": "#BC5215",
    "--ch3": "#24837B",
    "--line-ok": "rgba(111, 110, 105, 0.36)",
    "--line-inv": "rgba(175, 48, 41, 0.84)",
    "--font-display": '"Newsreader", "Iowan Old Style", "Charter", Georgia, serif',
    "--font-body": '"IBM Plex Sans", -apple-system, BlinkMacSystemFont, sans-serif',
    "--font-ui": '"IBM Plex Sans", -apple-system, sans-serif',
    "--font-mono": '"IBM Plex Mono", "SF Mono", Menlo, monospace',
    "--radius-sm": "3px",
    "--radius-md": "5px",
    "--radius-lg": "6px",
    "--shadow-card": "none",
    "--prose-width": "68ch",
    "--body-size": "16.5px",
    "--body-lh": "1.7",
    "--h1-weight": "500",
    "--h2-weight": "500",
    "--h1-tracking": "-0.022em",
}

FLEXOKI_FONTS_URL = (
    "https://fonts.googleapis.com/css2?"
    "family=IBM+Plex+Mono:wght@400;500;600&"
    "family=IBM+Plex+Sans:ital,wght@0,400..600;1,400&"
    "family=Newsreader:ital,opsz,wght@0,6..72,400..600;1,6..72,400..500&"
    "display=swap"
)

HEX_RE = re.compile(r"#[0-9a-fA-F]{3,8}\b")


class _LinkCollector(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.refs: list[str] = []
        self.ids: set[str] = set()
        self.html_attrs: dict[str, str | None] = {}

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attr_map = dict(attrs)
        if tag == "html":
            self.html_attrs = attr_map
        elem_id = attr_map.get("id")
        if elem_id:
            self.ids.add(elem_id)
        for key in ("href", "src"):
            val = attr_map.get(key)
            if val is not None:
                self.refs.append(val)


def _require(cond: bool, msg: str) -> None:
    if not cond:
        raise AssertionError(msg)


def _verify_css(styles_path: Path) -> None:
    text = styles_path.read_text(encoding="utf-8")
    root_match = re.search(
        r":root,\s*html\[data-design=\"flexoki\"\]\s*\{(.*?)\n\}",
        text,
        re.S,
    )
    _require(root_match is not None, "styles.css missing :root, html[data-design=\"flexoki\"] token block")
    assert root_match is not None
    token_block = root_match.group(1)

    parsed_tokens: dict[str, str] = {}
    for line in token_block.splitlines():
        m = re.match(r"^\s*(--[a-z0-9-]+)\s*:\s*(.+?)\s*;\s*$", line)
        if m:
            parsed_tokens[m.group(1)] = m.group(2)

    _require(
        len(EXPECTED_FLEXOKI_TOKENS) == 50,
        f"internal invariant error: expected 50 tokens, got {len(EXPECTED_FLEXOKI_TOKENS)}",
    )
    missing = set(EXPECTED_FLEXOKI_TOKENS) - set(parsed_tokens)
    extra = set(parsed_tokens) - set(EXPECTED_FLEXOKI_TOKENS)
    _require(not missing, f"missing Flexoki tokens in styles.css: {sorted(missing)}")
    _require(not extra, f"unexpected tokens in styles.css :root: {sorted(extra)}")
    for k, expected in EXPECTED_FLEXOKI_TOKENS.items():
        _require(
            parsed_tokens[k] == expected,
            f"token {k} mismatch: got {parsed_tokens[k]!r}, expected {expected!r}",
        )

    # Check Mode A rules & anti-slop invariants outside the :root token block
    after_root = text[root_match.end() :]
    _require(
        'html[data-design="flexoki"] .card h3' in after_root,
        "styles.css missing Flexoki structural override for .card h3",
    )
    _require(".tldr-box" in after_root, "styles.css missing .tldr-box rule")
    _require(".design-dock" not in text, "Mode A site must omit .design-dock")
    _require(".design-trigger-btn" not in text, "Mode A site must omit .design-trigger-btn")
    _require("padding-bottom: 5.5rem" not in text, "Mode A site must omit dock padding-bottom")
    _require("999px" not in text, "anti-slop violation: 999px pill radius found in styles.css")

    # Verify zero hardcoded hex literals outside :root and .preset-btn.active #FFFFFF
    allowed_active = re.sub(
        r"\.preset-btn\.active\s*\{[^}]*\}",
        "",
        after_root,
        flags=re.S,
    )
    bad_hexes = HEX_RE.findall(allowed_active)
    _require(not bad_hexes, f"hardcoded hex colors found in component CSS: {bad_hexes}")


def _verify_js(js_path: Path) -> None:
    text = js_path.read_text(encoding="utf-8")
    # Note: &#39; in string literal esc() is an HTML entity, not a CSS color hex; filter HTML entity forms
    raw_without_entities = re.sub(r"&#[0-9a-fA-F]+;", "", text)
    bad_hexes = HEX_RE.findall(raw_without_entities)
    _require(not bad_hexes, f"hardcoded hex colors found in benchmarks.js: {bad_hexes}")
    _require("logical" in text, "benchmarks.js must explicitly label zero-copy / shared GiB/s as logical")


def _verify_html(html_path: Path, dist_dir: Path) -> None:
    text = html_path.read_text(encoding="utf-8")
    parser = _LinkCollector()
    parser.feed(text)

    _require(
        parser.html_attrs.get("lang") == "en"
        and parser.html_attrs.get("data-design") == "flexoki",
        f"{html_path}: <html> must have lang='en' data-design='flexoki'",
    )
    _require(FLEXOKI_FONTS_URL in text, f"{html_path}: missing exact Flexoki Google Fonts <link>")
    _require("https://fonts.googleapis.com" in text, f"{html_path}: missing fonts.googleapis.com preconnect")
    _require("https://fonts.gstatic.com" in text, f"{html_path}: missing fonts.gstatic.com preconnect")

    no_entities = re.sub(r"&#[0-9a-fA-F]+;|&#x[0-9a-fA-F]+;", "", text)
    bad_hexes = HEX_RE.findall(no_entities)
    _require(not bad_hexes, f"{html_path}: hardcoded hex literal found: {bad_hexes}")

    for ref in parser.refs:
        if not ref or ref.startswith(("http://", "https://", "mailto:", "data:")):
            continue
        _require(ref != "#", f"{html_path}: bare '#' anchor link found")
        if ref.startswith("#"):
            _require(
                ref[1:] in parser.ids,
                f"{html_path}: broken internal fragment link {ref!r}",
            )
            continue
        path_part, frag = (ref.split("#", 1) + [""])[:2]
        clean = path_part.split("?", 1)[0]
        target = (html_path.parent / clean).resolve()
        if target.is_dir():
            target = target / "index.html"
        _require(
            target.is_file() and dist_dir.resolve() in target.parents,
            f"{html_path}: broken local asset/page link {ref!r} -> {target}",
        )
        if frag:
            target_parser = _LinkCollector()
            target_parser.feed(target.read_text(encoding="utf-8"))
            _require(
                frag in target_parser.ids,
                f"{html_path}: broken fragment {ref!r} (missing id={frag!r} in {target})",
            )


def _verify_data(data_path: Path, benchmarks_html: Path) -> None:
    doc = json.loads(data_path.read_text(encoding="utf-8"))
    _require("macos_arm64" in doc["platforms"], "missing macos_arm64 platform metadata")
    _require("linux_x86_64" in doc["platforms"], "missing linux_x86_64 platform metadata")
    _require("linux_x86_64_xeon" in doc["platforms"], "missing linux_x86_64_xeon platform metadata")
    _require(len(doc["suites"]) == 15, f"expected 15 suites (14 release + torch-macos), got {len(doc['suites'])}")
    _require(len(doc["entries"]) == 319, f"expected 319 benchmark rows (102+102+102+13), got {len(doc['entries'])}")

    logical_rows = [e for e in doc["entries"] if e.get("is_logical_bandwidth")]
    _require(len(logical_rows) > 0, "expected zero-copy / shared rows marked is_logical_bandwidth")

    raw_spsc_path = SITE_ROOT.parent / "benchmarks" / "results" / "release-0.1.0-queues-spsc-64b.json"
    _require(raw_spsc_path.is_file(), f"missing benchmark fixture {raw_spsc_path}")
    raw_spsc = json.loads(raw_spsc_path.read_text(encoding="utf-8"))
    by_queue = {
        e["queue"]: e
        for e in doc["entries"]
        if e.get("platform") == "macos_arm64" and e.get("suite") == "queues-spsc-64b"
    }
    _require(len(by_queue) == len(raw_spsc["summary"]), "queues-spsc-64b entry count mismatch")
    for summary_item in raw_spsc["summary"]:
        q = summary_item["queue"]
        expected = summary_item["metrics"]["messages_per_second"]["median"]
        actual = by_queue[q]["metrics"]["messages_per_second"]["median"]
        _require(
            abs(actual - expected) <= 1e-9 * max(1.0, abs(expected)),
            f"queues-spsc-64b median mismatch for {q}: {actual} != {expected}",
        )

    html_text = benchmarks_html.read_text(encoding="utf-8").lower()
    _require("logical" in html_text, "benchmarks/index.html must explain logical bandwidth on zero-copy claims")
    _require("1p" in html_text and "ping-pong" in html_text, "benchmarks/index.html must state 1P->1C ping-pong RTT topology")


def verify_dist(dist_dir: Path) -> None:
    _require((dist_dir / ".nojekyll").is_file(), "missing .nojekyll in build output")
    _require((dist_dir / "index.html").is_file(), "missing root index.html")
    _require((dist_dir / "benchmarks" / "index.html").is_file(), "missing benchmarks/index.html")

    _verify_css(dist_dir / "assets" / "styles.css")
    _verify_js(dist_dir / "assets" / "benchmarks.js")
    for html_file in sorted(dist_dir.rglob("*.html")):
        _verify_html(html_file, dist_dir)
    _verify_data(dist_dir / "assets" / "benchmark-data.json", dist_dir / "benchmarks" / "index.html")
    print(f"Site verification passed for {dist_dir}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--dist",
        type=Path,
        default=SITE_ROOT / "_dist",
        help="built static site directory to verify",
    )
    args = parser.parse_args()
    verify_dist(args.dist.resolve())


if __name__ == "__main__":
    try:
        main()
    except AssertionError as exc:
        print(f"Verification failed: {exc}", file=sys.stderr)
        sys.exit(1)
