# Design System Specification: Technical Editorial & Interactive Explainers

Agent specification for selecting, composing, and implementing the visual styles defined in [`docs/kendall_tau.html`](docs/kendall_tau.html).

> **Note on Style Count (6 Alternates + 1 Default = 7 Presets):**
> [`docs/kendall_tau.html`](docs/kendall_tau.html) ships **7 selectable `data-design` presets** (keyboard shortcuts `1`–`7`): **`flexoki`** as the `:root` default (`1`), plus **6 alternate styles** (`swiss`, `ft`, `tufte`, `everforest`, `oxide`, `kanagawa`)—spanning **5 light/paper-stock** designs and **2 dark studio/bench** designs. All 7 styles are documented in full below so agents have complete parity with the reference implementation.

---

## 1. Architecture Overview & Quick Selection Guide

[`docs/kendall_tau.html`](docs/kendall_tau.html) separates **semantic document structure** from **theme tokens and structural overrides** via `<html lang="en" data-design="<id>">`. Switching styles swaps **50 CSS custom properties** alongside targeted structural rules (border styles, card framing, masthead borders, typography scale, and graticule backgrounds).

### Quick Decision Matrix

| Key | `data-design` ID | Style Name & Lineage | Polarity | Font Pairing (Display / Body / UI / Mono) | Corners & Surface | Best Suited For (Choose When...) | Avoid When... |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`1`** | `flexoki` *(default)* | **Flexoki Ink & Paper** (Steph Ango / Artisanal Essay) | Light (warm cream `#FFFCF0`) | `Newsreader` / `IBM Plex Sans` / `IBM Plex Sans` / `IBM Plex Mono` | `3–6px`, hairline borders, flat | **Default engineering essay**, architecture notes, postmortems, general interactive explainers mixing prose, math, and widgets. | You need strict clinical/hardware minimalism (`swiss`), dark workbench telemetry (`oxide`), or pure mathematical monograph aesthetics (`tufte`). |
| **`2`** | `swiss` | **Braun / Swiss Grid** (Dieter Rams / International Typographic) | Light (matte grey `#F3F2EE` + `#FFFFFF`) | `Space Grotesk` / `IBM Plex Sans` / `IBM Plex Sans` / `IBM Plex Mono` | **`0px` everywhere**, `1px–1.5px` solid black rules, flat | **Wire-format specs, RFCs, hardware datasheets, systems rubrics, dense tabular matrices** where discipline and precision matter most. | Soft narrative storytelling, literary essays, or gentle onboarding docs where stark black rules and `0px` edges feel too severe. |
| **`3`** | `ft` | **Financial Times Broadsheet** (FT Origami Salmon & Claret) | Light (salmon newsprint `#FFF1E5`) | `Fraunces` / `Newsreader` / `DM Sans` / `JetBrains Mono` | `2px`, unboxed top/bottom rules, flat | **Quant finance, trading infrastructure, market microstructure, latency economics, executive technical briefings** with persuasive narrative flow. | Pure dark-mode tooling, heavy software API tutorials, or contexts where salmon newsprint + drop-cap feels stylistically off-brand. |
| **`4`** | `tufte` | **Academic Monograph** (Edward Tufte / Distill.pub / ACM Press) | Light (ivory stock `#FFFFFC`) | `Crimson Pro` / `Crimson Pro` / `DM Sans` / `JetBrains Mono` | `2–3px`, open booktabs rules, flat | **Mathematical proofs, statistical analyses, formal verification notes, CS/ML whitepapers** rich in equations, theorems, and citations. | Telemetry dashboards, dense hardware registers, or multi-panel interactive benches where `19.5px` serif body competes with controls. |
| **`5`** | `everforest` | **Everforest Botanical Studio** (Calm Scandi-Botanical) | Light page + **Dark code blocks** (`#F3F5F0` / `#272E33`) | `Fraunces` / `DM Sans` / `DM Sans` / `JetBrains Mono` | `5–10px` (softest), subtle ambient shadow | **SDK walkthroughs, developer tutorials, onboarding guides, code-heavy cookbooks** that benefit from calming readability and high-contrast dark syntax blocks. | Strict typographic grids (`swiss`), finance briefings (`ft`), or full dark-mode instrumentation (`oxide`). |
| **`6`** | `oxide` | **Oxide Logic Analyzer** (Dark Hardware Bench & Phosphor) | Dark (anodized carbon `#111311`) | `Space Grotesk` / `IBM Plex Sans` / `IBM Plex Sans` / `JetBrains Mono` | `2–4px`, dark shadows, `18px` dot-grid stage | **Performance profilers, flame/timeline inspectors, kernel/networking telemetry, hardware benches, live diagnostic sandboxes**. | Long-form literary essays or print-like whitepapers where glowing phosphor mint (`#4FD1A5`) and CRT amber (`#E5A93B`) feel too terminal-like. |
| **`7`** | `kanagawa` | **Kanagawa Sumi-e** (Hokusai Woodblock Dark Studio) | Dark (sumi-ink `#1F1F28`) | `Newsreader` / `DM Sans` / `DM Sans` / `JetBrains Mono` | `4–8px`, deep ambient shadow | **Low-glare dark-mode long-form essays, compiler/PL design notes, evening reading experiences** that want warmth and editorial poise rather than hardware neon. | Stark corporate/regulatory specs (`swiss`), print-ready whitepapers (`tufte`), or clinical oscilloscope telemetry (`oxide`). |

### Agent Selection Heuristic (Decision Tree)

When generating a new technical HTML document, choose a default style in this order:

1. **Need dark mode?**
   - Heavy charts, timelines, hardware/trace diagnostics, oscilloscope grids → **`oxide`**
   - Narrative essay, PL/systems architecture, serene low-glare reading → **`kanagawa`**
2. **Need light mode with a strong domain aesthetic?**
   - Formal proofs, equations, probability bounds, academic tone → **`tufte`**
   - Financial/trading systems, benchmarks-as-economics, broadsheet prose → **`ft`**
   - Binary protocol layouts, strict specs, crisp engineering matrices → **`swiss`**
   - Code-heavy SDK guide / workshop where dark code blocks should pop off a calm page → **`everforest`**
3. **General-purpose engineering guide or unsure?**
   - Default to **`flexoki`**, and include the **Multi-Style Switcher Dock** (see [Section 5](#5-implementation-modes-single-theme-vs-multi-theme-switcher-protocol)) so readers can switch instantly via keys `1`–`7` or `?design=<id>`.

---

## 2. Style-by-Style Deep Dive & Structural Rules

> **Critical Implementation Warning:**
> The styles in [`docs/kendall_tau.html`](docs/kendall_tau.html) are **not** just CSS variable swaps. Themes `swiss`, `ft`, `tufte`, `everforest`, `oxide`, and `kanagawa` depend on targeted `html[data-design="..."]` structural rules (card borders, drop-caps, table gridlines, slider thumbs, canvas graticules). Always carry over both the **50 CSS variables** and the **structural overrides** for any chosen style.

---

### 1. `flexoki` — Flexoki Ink & Paper *(Default `:root`)*

- **Lineage & Mood:** Inspired by Steph Ango's Flexoki palette. Warm, unbleached paper stock (`#FFFCF0`) paired with deep charcoal fountain-pen ink (`#100F0F`) and muted mineral/cyan-teal accents (`#24837B`). Feels tactile, thoughtful, and fatigue-free for long technical reads.
- **Typography & Measure:**
  - Display: `"Newsreader", "Iowan Old Style", "Charter", Georgia, serif` (`h1`/`h2` weight `500`, `h1` tracking `-0.022em`).
  - Body & UI: `"IBM Plex Sans"` (`16.5px`, line-height `1.7`, prose measure `68ch`).
  - Mono: `"IBM Plex Mono"` (with tabular figures and slashed zero `"zero" 1`).
- **Geometry & Surfaces:** Subtle `3px / 5px / 6px` border radii, `1px solid #E6E4D9` borders, `#FAF8EC` cards, `#F2F0E5` subtle wells and code blocks, `box-shadow: none`.
- **Structural Overrides:**
  - **UI-font card headings:** `html[data-design="flexoki"] .card h3` switches from display serif to `var(--font-ui)` at `0.98rem` so interactive widgets stay compact and instrument-like while `h1`/`h2` remain editorial serif.
  - **Ledger TL;DR:** `.tldr-box` uses `border-top: 1.5px solid var(--rule-heavy)`, `border-bottom: 1px solid var(--border-strong)`, and `border-radius: 0` (no left accent stripe).

---

### 2. `swiss` — Braun / Swiss Grid

- **Lineage & Mood:** Dieter Rams' Braun industrial design and Swiss International Typographic Style. Matte warm-grey casing (`#F3F2EE`), stark `#FFFFFF` instrument panels, black structural frames (`#141413`), and Signal Vermilion (`#D9381E`) accents. High-contrast, clinical, zero ornament.
- **Typography & Measure:**
  - Display: `"Space Grotesk", "Helvetica Neue", Arial, sans-serif` (`h1`/`h2` weight `600`, tight `h1` tracking `-0.03em`).
  - Body & UI: `"IBM Plex Sans"` (`16px`, line-height `1.65`, prose measure `68ch`).
  - Mono: `"IBM Plex Mono"`.
- **Geometry & Surfaces:** **Strict `0px` border radius (`--radius-sm/md/lg: 0px`)**, `shadow-card: none`.
- **Mandatory Structural Overrides:**
  - **Opaque crisp masthead:** `.topbar` disables `backdrop-filter: none`, sets solid `background: var(--bg)`, and uses `border-bottom: 1.5px solid var(--text)`.
  - **Square indicators:** `.swatch-dot` and `.ch-dot` override `border-radius: 0`.
  - **Compartmentalized TL;DR grid:** `.tldr-box` uses `border: 1.5px solid var(--text); padding: 0; background: var(--surface);`; `.tldr-title` becomes a full-bleed header bar (`padding: 0.55rem 1rem; border-bottom: 1px solid var(--text); background: var(--bg-subtle); color: var(--text)`); `.tldr-grid` sets `gap: 0` and `.tldr-item` adds `padding: 1rem; border-right: 1px solid var(--border)` (dropped on `:last-child`).
  - **Hard structural dividers & uppercase section tags:** `section` uses `border-top: 1.5px solid var(--text)`; `.section-num` switches to `color: var(--accent); font-weight: 600; text-transform: uppercase`.
  - **Full black-ink framing:** `.card`, `.failure-card`, `.math-block`, `.scale-track`, and `.sandbox-metrics` all enforce `1px solid var(--text)`.
  - **Inverted active preset buttons:** `.preset-btn.active` uses black-on-white inversion (`background: var(--text); border-color: var(--text); color: var(--surface)`) instead of the accent fill so vermilion remains reserved for signals and alerts.
  - **Hardware fader slider thumb:** `input[type="range"]::-webkit-slider-thumb` becomes a sharp `10px × 16px` rectangular fader (`border-radius: 0; border: 1px solid var(--text); box-shadow: none`).
  - **Full boxed spec-grid tables:** `.table-wrap` uses `border: 1px solid var(--text); background: var(--surface)`; `th` uses `background: var(--bg-subtle); color: var(--text); border-bottom: 1px solid var(--text)`; `th, td` add vertical cell rules (`border-right: 1px solid var(--border)`, cleared on `:last-child`).

---

### 3. `ft` — Financial Times Broadsheet

- **Lineage & Mood:** Authentic Financial Times Origami salmon newsprint (`#FFF1E5`), FT Claret (`#990F3D`) primary accent, and FT Teal (`#0D7680`) positive indicators. Authoritative, analytical, built for narrative economics, market microstructure, and benchmark commentary.
- **Typography & Measure:**
  - Display: `"Fraunces", "Playfair Display", Georgia, serif` (`h1`/`h2` weight `600`, `h1` tracking `-0.025em`).
  - Body: `"Newsreader", Georgia, serif` (`18px`, line-height `1.68`, prose measure `66ch`).
  - UI: `"DM Sans"` — prevents editorial serif bloat inside buttons, badges, and tables.
  - Mono: `"JetBrains Mono"`.
- **Geometry & Surfaces:** Minimal `2px` radii, `shadow-card: none`, translucent warm newsprint cards (`#FFF8F2` / `#FFFDFB`).
- **Mandatory Structural Overrides:**
  - **Claret masthead stripe:** `.topbar` adds `border-top: 4px solid var(--accent); border-bottom: 1px solid var(--border-strong)`.
  - **Broadsheet kicker eyebrow:** `.eyebrow` uses `font-family: var(--font-ui); text-transform: uppercase; font-weight: 600; letter-spacing: 0.08em; font-size: 0.74rem`.
  - **Heavy column rules:** `section` uses `border-top: 2px solid var(--rule-heavy)`.
  - **Drop-cap lead paragraph:** The first paragraph of the opening section (`#why-not-naive > p:first-of-type::first-letter`) renders a 3-line Claret drop-cap (`font-family: var(--font-display); float: left; font-size: 3.35rem; line-height: 0.84; padding-right: 0.5rem; padding-top: 0.12rem; color: var(--accent); font-weight: 600`). *(When adapting to new documents, target the opening section ID or a `.lead-dropcap` class.)*
  - **Unboxed horizontal-rule cards:** `.card` sets `border: none; border-top: 2px solid var(--rule-heavy); border-bottom: 1px solid var(--border-strong); padding: 1.35rem 1.25rem`; `.failure-card` sets `border: none; border-top: 2px solid var(--border-strong); border-bottom: 1px solid var(--border); padding: 1rem 0.85rem; background: transparent`.
  - **UI-font card headings & italic math:** `.card h3` uses `var(--font-ui)` at `0.98rem`; `.math-eq` renders in `var(--font-display)`, `font-style: italic`, `1.42rem`.

---

### 4. `tufte` — Academic Monograph

- **Lineage & Mood:** Edward Tufte, Distill.pub, and ACM Press monographs. Crisp ivory book stock (`#FFFFFC`), deep Prussian slate-blue (`#1B4965`), muted crimson keywords (`#8B2635`), and generous book-grade leading.
- **Typography & Measure:**
  - Display & Body: `"Crimson Pro", "ETBembo", Baskerville, Georgia, serif` (`19.5px`, line-height `1.66`, prose measure `66ch`, `h1`/`h2` weight `500`, `h1` tracking `-0.015em`).
  - UI: `"DM Sans"`.
  - Mono: `"JetBrains Mono"`.
- **Geometry & Surfaces:** Subtle `2px / 3px / 3px` radii, `shadow-card: none`, open booktabs-style rules.
- **Mandatory Structural Overrides:**
  - **Centered monograph title page:** `.hero` sets `text-align: center; max-width: 860px; margin: 0 auto 3.25rem`; `h1` centers with `max-width: 28ch`; `.subtitle` centers with `font-style: italic`; `.eyebrow` switches to `font-family: var(--font-body); font-style: italic; font-size: 0.98rem; letter-spacing: 0; color: var(--text-muted)`.
  - **Journal-abstract TL;DR:** `.tldr-box` becomes transparent (`background: transparent; border-top: 1px solid var(--border-strong); border-bottom: 1px solid var(--border-strong); border-radius: 0; padding: 1.35rem 0.5rem`); `.tldr-title` uses `var(--font-display)`, `font-variant: small-caps`, centered at `0.95rem`; `.tldr-grid` switches from 4 columns to a balanced **2-column** grid (`repeat(2, 1fr); gap: 1.2rem 2.2rem`, collapsing to `1fr` under `600px`); `.tldr-item` uses `var(--font-body)` at `0.96rem`.
  - **Borderless sections & italic numbering:** `section` removes top dividers (`border-top: none; padding-top: 0.5rem`); `.section-num` renders in `var(--font-display); font-style: italic; font-size: 0.95rem; letter-spacing: 0`.
  - **Unboxed inline code:** `p code, li code, td code` drop the background pill (`background: transparent; padding: 0; font-size: 0.82em; color: var(--accent)`) so prose reads like a typeset LaTeX monograph.
  - **Open booktabs math, code listings, and light table rules:** `.math-block` removes side borders (`background: transparent; border: none; border-top: 1px solid var(--border-strong); border-bottom: 1px solid var(--border-strong); border-radius: 0`) and `.math-eq` renders in `1.42rem` italic serif; `pre` sets `border-left: none; border-right: none; border-radius: 0`; `td` uses lighter row hairlines (`border-bottom: 1px solid rgba(184, 181, 170, 0.35)`).
  - **Note:** Unlike `flexoki`/`ft`/`everforest`/`kanagawa`, `tufte` keeps `.card h3` in `var(--font-display)` (`Crimson Pro`) at `1.14rem`.

---

### 5. `everforest` — Everforest Botanical Studio

- **Lineage & Mood:** Calm Scandinavian botanical studio inspired by the Everforest palette. Soft sage-stone paper (`#F3F5F0`), crisp light surfaces (`#FAFBF8`, `#FFFFFF`), forest pine accents (`#2F6346`), and terracotta warnings/errors (`#B84A39`).
- **Typography & Measure:**
  - Display: `"Fraunces", Georgia, serif` (`h1`/`h2` weight `500`, `h1` tracking `-0.022em`).
  - Body & UI: `"DM Sans"` (`16.5px`, line-height `1.72`, prose measure `68ch`).
  - Mono: `"JetBrains Mono"`.
- **Geometry & Surfaces:** Softest rounded geometry (`5px / 8px / 10px` radii) with gentle ambient elevation (`0 2px 10px rgba(35, 44, 39, 0.035)`).
- **Signature Hybrid Trait & Structural Overrides:**
  - **Dark code blocks on a light page:** `everforest` is the only light style with dark `--code-bg: #272E33`, `--code-border: #374145`, and warm parchment `--code-text: #D3C6AA` paired with Everforest syntax tokens (`--syn-kw: #E67E80`, `--syn-fn: #7FBBB3`, `--syn-ty: #A7C080`, `--syn-cm: #859289`, `--syn-nu: #D699B6`). Ensure `pre` has no light-theme assumptions when styling code headers or copy buttons.
  - **Top-accented rounded TL;DR card:** `.tldr-box` uses `border: 1px solid var(--border); border-top: 2px solid var(--accent); border-radius: var(--radius-md)`.
  - **UI-font card headings:** `.card h3` uses `var(--font-ui)` (`0.98rem`).

---

### 6. `oxide` — Oxide Logic Analyzer

- **Lineage & Mood:** Dark anodized carbon bench (`#111311`) inspired by Oxide Computer hardware ergonomics and phosphor oscilloscopes. Recessed charcoal wells (`#0B0D0B`, `#0A0C0A`), Phosphor Mint (`#4FD1A5`) primary & good states, CRT Amber (`#E5A93B`) warnings, and Signal Coral (`#F06449`) errors.
- **Typography & Measure:**
  - Display: `"Space Grotesk", sans-serif` (`h1`/`h2` weight `600`, `h1` tracking `-0.025em`).
  - Body & UI: `"IBM Plex Sans"` (`16px`, line-height `1.68`, widest measure `70ch`).
  - Mono: `"JetBrains Mono"`.
- **Geometry & Surfaces:** Machined `2px / 3px / 4px` radii with deep dark shadow (`0 6px 22px rgba(0, 0, 0, 0.32)`).
- **Mandatory Structural Overrides:**
  - **Oscilloscope dot-matrix graticule:** `.bipartite-wrapper` and `.timeline-panel` render an `18px × 18px` radial dot grid (`background-image: radial-gradient(rgba(120, 126, 116, 0.22) 1px, transparent 1px); background-size: 18px 18px`). Apply this pattern to any interactive trace/diagram stage in `oxide`.
  - **High-contrast active buttons:** Because `--accent` (`#4FD1A5`) is bright, `.preset-btn.active` MUST override text color to `#111311` with `font-weight: 600` (white `#FFFFFF` text on `#4FD1A5` fails WCAG contrast).
  - **Note:** `.card h3` inherits `Space Grotesk` (`var(--font-display)`) at `1.14rem`.

---

### 7. `kanagawa` — Kanagawa Sumi-e

- **Lineage & Mood:** Dark studio theme based on Hokusai woodblock pigments and the Kanagawa color scheme. Deep sumi-ink dusk (`#1F1F28`) canvas, `#16161D` wells, warm Fuji washi parchment text (`#DCD7BA` — intentionally avoiding harsh `#FFFFFF`), Wave blue (`#7FB4CA`) accent, Spring moss (`#98BB6C`) good, and Carp gold (`#E6C384`) warning.
- **Typography & Measure:**
  - Display: `"Newsreader", Georgia, serif` (`h1`/`h2` weight `500`, `h1` tracking `-0.02em`).
  - Body & UI: `"DM Sans"` (`16.5px`, line-height `1.7`, prose measure `68ch`).
  - Mono: `"JetBrains Mono"`.
- **Geometry & Surfaces:** Balanced `4px / 6px / 8px` radii with deep sumi elevation (`0 8px 26px rgba(10, 10, 14, 0.32)`).
- **Mandatory Structural Overrides:**
  - **Top-accented rounded TL;DR card:** Shares `.tldr-box` rule with `everforest` (`border: 1px solid var(--border); border-top: 2px solid var(--accent); border-radius: var(--radius-md)`).
  - **UI-font card headings:** `.card h3` switches to `var(--font-ui)` (`0.98rem`).
  - **High-contrast active buttons:** `.preset-btn.active` overrides text color to `#111311` with `font-weight: 600` on `--accent` (`#7FB4CA`) fill.

---

## 3. Complete Token Reference Contract (All 50 CSS Variables)

Every style block in [`docs/kendall_tau.html`](docs/kendall_tau.html) defines the exact same **50 CSS custom properties**. Agents generating or auditing a style must supply all 50 tokens.

### Surfaces, Borders & Text Hierarchy

| Token | `1. flexoki` | `2. swiss` | `3. ft` | `4. tufte` | `5. everforest` | `6. oxide` | `7. kanagawa` |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `--bg` | `#FFFCF0` | `#F3F2EE` | `#FFF1E5` | `#FFFFFC` | `#F3F5F0` | `#111311` | `#1F1F28` |
| `--bg-subtle` | `#F2F0E5` | `#E8E6DF` | `#F2DFCE` | `#F5F3EB` | `#E7ECE3` | `#0B0D0B` | `#16161D` |
| `--surface` | `#FAF8EC` | `#FFFFFF` | `#FFF8F2` | `#FCFBF7` | `#FAFBF8` | `#171A17` | `#262631` |
| `--surface-elevated` | `#FFFCF0` | `#FFFFFF` | `#FFFDFB` | `#FFFFFC` | `#FFFFFF` | `#1E221E` | `#2D2D3A` |
| `--border` | `#E6E4D9` | `#CFCBC0` | `#E0CBB9` | `#DFDDD4` | `#D6DFD1` | `#282D28` | `#363646` |
| `--border-strong` | `#CECDC3` | `#141413` | `#B8A392` | `#B8B5AA` | `#BCC9B6` | `#3A413A` | `#49495D` |
| `--rule-heavy` | `#100F0F` | `#141413` | `#262A33` | `#181816` | `#27312B` | `#4FD1A5` | `#DCD7BA` |
| `--text` | `#100F0F` | `#141413` | `#262A33` | `#181816` | `#232C27` | `#E5E7E1` | `#DCD7BA` |
| `--text-secondary` | `#343331` | `#333330` | `#3B3632` | `#302F2C` | `#3E4A43` | `#B4B8AF` | `#C8C093` |
| `--text-muted` | `#6F6E69` | `#6A6963` | `#69605A` | `#6B6860` | `#6A786F` | `#787E74` | `#8A8980` |

### Accent & Semantic Status Triads

| Token | `1. flexoki` | `2. swiss` | `3. ft` | `4. tufte` | `5. everforest` | `6. oxide` | `7. kanagawa` |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `--accent` | `#24837B` | `#D9381E` | `#990F3D` | `#1B4965` | `#2F6346` | `#4FD1A5` | `#7FB4CA` |
| `--accent-soft` | `rgba(36, 131, 123, 0.09)` | `rgba(217, 56, 30, 0.08)` | `rgba(153, 15, 61, 0.08)` | `rgba(27, 73, 101, 0.07)` | `rgba(47, 99, 70, 0.09)` | `rgba(79, 209, 165, 0.11)` | `rgba(127, 180, 202, 0.12)` |
| `--accent-border` | `rgba(36, 131, 123, 0.36)` | `#D9381E` | `rgba(153, 15, 61, 0.42)` | `rgba(27, 73, 101, 0.36)` | `rgba(47, 99, 70, 0.35)` | `rgba(79, 209, 165, 0.42)` | `rgba(127, 180, 202, 0.42)` |
| `--good` | `#66800B` | `#16653E` | `#0D7680` | `#2A6F4E` | `#3A7D44` | `#4FD1A5` | `#98BB6C` |
| `--good-soft` | `rgba(102, 128, 11, 0.09)` | `rgba(22, 101, 62, 0.08)` | `rgba(13, 118, 128, 0.09)` | `rgba(42, 111, 78, 0.08)` | `rgba(58, 125, 68, 0.09)` | `rgba(79, 209, 165, 0.10)` | `rgba(152, 187, 108, 0.11)` |
| `--good-border` | `rgba(102, 128, 11, 0.34)` | `rgba(22, 101, 62, 0.45)` | `rgba(13, 118, 128, 0.38)` | `rgba(42, 111, 78, 0.35)` | `rgba(58, 125, 68, 0.32)` | `rgba(79, 209, 165, 0.36)` | `rgba(152, 187, 108, 0.36)` |
| `--warn` | `#BC5215` | `#B25E00` | `#A85400` | `#9A6316` | `#B07119` | `#E5A93B` | `#E6C384` |
| `--warn-soft` | `rgba(188, 82, 21, 0.09)` | `rgba(178, 94, 0, 0.08)` | `rgba(168, 84, 0, 0.09)` | `rgba(154, 99, 22, 0.08)` | `rgba(176, 113, 25, 0.09)` | `rgba(229, 169, 59, 0.11)` | `rgba(230, 195, 132, 0.11)` |
| `--warn-border` | `rgba(188, 82, 21, 0.34)` | `rgba(178, 94, 0, 0.45)` | `rgba(168, 84, 0, 0.38)` | `rgba(154, 99, 22, 0.35)` | `rgba(176, 113, 25, 0.34)` | `rgba(229, 169, 59, 0.38)` | `rgba(230, 195, 132, 0.36)` |
| `--bad` | `#AF3029` | `#C81E1E` | `#B81D24` | `#9E2A2B` | `#B84A39` | `#F06449` | `#E46876` |
| `--bad-soft` | `rgba(175, 48, 41, 0.09)` | `rgba(200, 30, 30, 0.08)` | `rgba(184, 29, 36, 0.09)` | `rgba(158, 42, 43, 0.08)` | `rgba(184, 74, 57, 0.09)` | `rgba(240, 100, 73, 0.11)` | `rgba(228, 104, 118, 0.12)` |
| `--bad-border` | `rgba(175, 48, 41, 0.34)` | `rgba(200, 30, 30, 0.5)` | `rgba(184, 29, 36, 0.38)` | `rgba(158, 42, 43, 0.38)` | `rgba(184, 74, 57, 0.35)` | `rgba(240, 100, 73, 0.42)` | `rgba(228, 104, 118, 0.40)` |

### Code Blocks, Syntax Tokens & Data Series

Syntax classes in HTML map directly to `.kw` (`--syn-kw`), `.fn` (`--syn-fn`), `.ty` (`--syn-ty`), `.cm` (`--syn-cm`, italic), and `.nu` (`--syn-nu`). Categorical series `--ch0`..`--ch3` and graph edge states `--line-ok`/`--line-inv` power SVG/canvas visualizations without hardcoded hex values.

| Token | `1. flexoki` | `2. swiss` | `3. ft` | `4. tufte` | `5. everforest` | `6. oxide` | `7. kanagawa` |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `--code-bg` | `#F2F0E5` | `#EAE8E1` | `#F5E5D6` | `#F6F4EC` | `#272E33` | `#0A0C0A` | `#16161D` |
| `--code-border` | `#DAD8CE` | `#141413` | `#D9C3B0` | `#D5D2C6` | `#374145` | `#282D28` | `#2E2E3C` |
| `--code-text` | `#100F0F` | `#141413` | `#262A33` | `#1E1E1C` | `#D3C6AA` | `#DCE0D7` | `#DCD7BA` |
| `--syn-kw` | `#AF3029` | `#D9381E` | `#990F3D` | `#8B2635` | `#E67E80` | `#F06449` | `#957FB8` |
| `--syn-fn` | `#205EA6` | `#184E77` | `#0F5499` | `#1B4965` | `#7FBBB3` | `#5CCFE6` | `#7E9CD8` |
| `--syn-ty` | `#24837B` | `#16653E` | `#0D7680` | `#2A6F4E` | `#A7C080` | `#4FD1A5` | `#7AA89F` |
| `--syn-cm` | `#878580` | `#73726C` | `#7A6E65` | `#78756C` | `#859289` | `#697065` | `#727169` |
| `--syn-nu` | `#BC5215` | `#9A4E00` | `#A85400` | `#8F580A` | `#D699B6` | `#E5A93B` | `#D27E99` |
| `--ch0` | `#5E409D` | `#5B3E85` | `#990F3D` | `#882E72` | `#8C5E83` | `#C792EA` | `#957FB8` |
| `--ch1` | `#205EA6` | `#184E77` | `#0F5499` | `#1965B0` | `#3A7CA5` | `#5CCFE6` | `#7FB4CA` |
| `--ch2` | `#BC5215` | `#D9381E` | `#B85A00` | `#D95F02` | `#C46D3B` | `#E5A93B` | `#FFA066` |
| `--ch3` | `#24837B` | `#16653E` | `#0D7680` | `#2A6F4E` | `#2F6346` | `#4FD1A5` | `#98BB6C` |
| `--line-ok` | `rgba(111, 110, 105, 0.36)` | `rgba(20, 20, 19, 0.28)` | `rgba(59, 54, 50, 0.32)` | `rgba(107, 104, 96, 0.34)` | `rgba(106, 120, 111, 0.35)` | `rgba(120, 126, 116, 0.36)` | `rgba(138, 137, 128, 0.36)` |
| `--line-inv` | `rgba(175, 48, 41, 0.84)` | `rgba(217, 56, 30, 0.88)` | `rgba(153, 15, 61, 0.86)` | `rgba(158, 42, 43, 0.85)` | `rgba(184, 74, 57, 0.84)` | `rgba(240, 100, 73, 0.88)` | `rgba(228, 104, 118, 0.86)` |

### Typography, Radii & Rhythm Tokens

| Token | `1. flexoki` | `2. swiss` | `3. ft` | `4. tufte` | `5. everforest` | `6. oxide` | `7. kanagawa` |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `--font-display` | `"Newsreader", "Iowan Old Style", "Charter", Georgia, serif` | `"Space Grotesk", "Helvetica Neue", Arial, sans-serif` | `"Fraunces", "Playfair Display", Georgia, serif` | `"Crimson Pro", "ETBembo", Baskerville, Georgia, serif` | `"Fraunces", Georgia, serif` | `"Space Grotesk", sans-serif` | `"Newsreader", Georgia, serif` |
| `--font-body` | `"IBM Plex Sans", -apple-system, BlinkMacSystemFont, sans-serif` | `"IBM Plex Sans", "Helvetica Neue", Arial, sans-serif` | `"Newsreader", Georgia, serif` | `"Crimson Pro", "ETBembo", Baskerville, Georgia, serif` | `"DM Sans", -apple-system, sans-serif` | `"IBM Plex Sans", sans-serif` | `"DM Sans", -apple-system, sans-serif` |
| `--font-ui` | `"IBM Plex Sans", -apple-system, sans-serif` | `"IBM Plex Sans", sans-serif` | `"DM Sans", -apple-system, sans-serif` | `"DM Sans", -apple-system, sans-serif` | `"DM Sans", -apple-system, sans-serif` | `"IBM Plex Sans", sans-serif` | `"DM Sans", -apple-system, sans-serif` |
| `--font-mono` | `"IBM Plex Mono", "SF Mono", Menlo, monospace` | `"IBM Plex Mono", monospace` | `"JetBrains Mono", monospace` | `"JetBrains Mono", monospace` | `"JetBrains Mono", monospace` | `"JetBrains Mono", monospace` | `"JetBrains Mono", monospace` |
| `--radius-sm` | `3px` | `0px` | `2px` | `2px` | `5px` | `2px` | `4px` |
| `--radius-md` | `5px` | `0px` | `2px` | `3px` | `8px` | `3px` | `6px` |
| `--radius-lg` | `6px` | `0px` | `2px` | `3px` | `10px` | `4px` | `8px` |
| `--shadow-card` | `none` | `none` | `none` | `none` | `0 2px 10px rgba(35, 44, 39, 0.035)` | `0 6px 22px rgba(0, 0, 0, 0.32)` | `0 8px 26px rgba(10, 10, 14, 0.32)` |
| `--prose-width` | `68ch` | `68ch` | `66ch` | `66ch` | `68ch` | `70ch` | `68ch` |
| `--body-size` | `16.5px` | `16px` | `18px` | `19.5px` | `16.5px` | `16px` | `16.5px` |
| `--body-lh` | `1.7` | `1.65` | `1.68` | `1.66` | `1.72` | `1.68` | `1.7` |
| `--h1-weight` | `500` | `600` | `600` | `500` | `500` | `600` | `500` |
| `--h2-weight` | `500` | `600` | `600` | `500` | `500` | `600` | `500` |
| `--h1-tracking` | `-0.022em` | `-0.03em` | `-0.025em` | `-0.015em` | `-0.022em` | `-0.025em` | `-0.02em` |

### Minimal Google Fonts `<link>` Snippets

Include `preconnect` headers (`https://fonts.googleapis.com` and `https://fonts.gstatic.com` with `crossorigin`). For single-theme pages, load only the font families required by that style rather than all 8 families:

- **All 7 Styles (Multi-Theme Switcher):**
  `https://fonts.googleapis.com/css2?family=Crimson+Pro:ital,wght@0,400..700;1,400..600&family=DM+Sans:ital,opsz,wght@0,9..40,400..600;1,9..40,400&family=Fraunces:ital,opsz,wght@0,9..144,400..700;1,9..144,400..600&family=IBM+Plex+Mono:wght@400;500;600&family=IBM+Plex+Sans:ital,wght@0,400..600;1,400&family=JetBrains+Mono:wght@400;500;600&family=Newsreader:ital,opsz,wght@0,6..72,400..600;1,6..72,400..500&family=Space+Grotesk:wght@500..700&display=swap`
- **`flexoki` only:**
  `https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500;600&family=IBM+Plex+Sans:ital,wght@0,400..600;1,400&family=Newsreader:ital,opsz,wght@0,6..72,400..600;1,6..72,400..500&display=swap`
- **`swiss` only:**
  `https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500;600&family=IBM+Plex+Sans:ital,wght@0,400..600;1,400&family=Space+Grotesk:wght@500..700&display=swap`
- **`ft` only:**
  `https://fonts.googleapis.com/css2?family=DM+Sans:ital,opsz,wght@0,9..40,400..600;1,9..40,400&family=Fraunces:ital,opsz,wght@0,9..144,400..700;1,9..144,400..600&family=JetBrains+Mono:wght@400;500;600&family=Newsreader:ital,opsz,wght@0,6..72,400..600;1,6..72,400..500&display=swap`
- **`tufte` only:**
  `https://fonts.googleapis.com/css2?family=Crimson+Pro:ital,wght@0,400..700;1,400..600&family=DM+Sans:ital,opsz,wght@0,9..40,400..600;1,9..40,400&family=JetBrains+Mono:wght@400;500;600&display=swap`
- **`everforest` only:**
  `https://fonts.googleapis.com/css2?family=DM+Sans:ital,opsz,wght@0,9..40,400..600;1,9..40,400&family=Fraunces:ital,opsz,wght@0,9..144,400..700;1,9..144,400..600&family=JetBrains+Mono:wght@400;500;600&display=swap`
- **`oxide` only:**
  `https://fonts.googleapis.com/css2?family=IBM+Plex+Sans:ital,wght@0,400..600;1,400&family=JetBrains+Mono:wght@400;500;600&family=Space+Grotesk:wght@500..700&display=swap`
- **`kanagawa` only:**
  `https://fonts.googleapis.com/css2?family=DM+Sans:ital,opsz,wght@0,9..40,400..600;1,9..40,400&family=JetBrains+Mono:wght@400;500;600&family=Newsreader:ital,opsz,wght@0,6..72,400..600;1,6..72,400..500&display=swap`

---

## 4. Shared Editorial & Anti-"AI Slop" Component Rules

Regardless of which style is selected, enforce these invariants from [`docs/kendall_tau.html`](docs/kendall_tau.html):

1. **Zero Hardcoded Hexes in Components or SVGs:**
   All component CSS and dynamic SVG attributes must bind CSS variables (`var(--accent)`, `var(--bad)`, `var(--surface)`, `var(--ch0..3)`, `var(--line-ok)`, `var(--line-inv)`). Only `.design-dock` (which intentionally stays dark across light themes) and `.preset-btn.active` text contrast (`#FFFFFF` / `#111311`) use fixed contrast literals.
2. **Dual-Measure Layout:**
   Give interactive sandboxes, multi-column cards, and tables full stage width (`.container` `max-width: 1080px`, `.topbar-inner` `1140px`), while clamping prose readability:
   - `section > p, section > h3, section > ul`: `max-width: var(--prose-width)` (`66ch`–`70ch`)
   - `h1`: `max-width: 24ch` (`28ch` in `tufte`), `font-optical-sizing: auto`
   - `h2`: `max-width: 38ch`, `font-optical-sizing: auto`
3. **Strict Font Role Separation:**
   Never allow heavy editorial serifs (`Newsreader`, `Fraunces`, `Crimson Pro`) into controls, KPIs, or dense data tables. Explicitly assign `font-family: var(--font-ui)` to `.topbar-inner`, `.card`, `.failure-card`, `.math-caption`, `.scale-track`, `.table-wrap`, `.tldr-item` (overridden back to `var(--font-body)` only in `tufte`), `.preset-btn`, and `.design-trigger-btn`.
4. **Tabular Numerals & Slashed Zeros Everywhere Numbers Update:**
   Apply `font-variant-numeric: tabular-nums; font-feature-settings: "zero" 1;` on `code, pre, .mono` and `font-variant-numeric: tabular-nums;` on `.tabular` so live slider scrubbing never shifts layout widths.
5. **Typography-First Component Replacements (Anti-Slop Checklist):**

| Avoid (Generic LLM Pattern) | Use Instead (Pattern in `kendall_tau.html`) |
| :--- | :--- |
| Left-accented pastel TL;DR callout box | `.tldr-box` + `.tldr-grid` **Executive Ledger** (heavy top rule + bottom border, 4-column summary items). |
| Bubbly `border-radius: 999px` SaaS pill tags | Crisp `.badge` (`var(--radius-sm)`, `var(--font-mono)`, `0.71rem`, `uppercase`, `letter-spacing: 0.02em`, `1px` semantic border). |
| 5 disconnected grey KPI metric cards | Unified `.sandbox-metrics` > `.metric-tile` **Horizontal Metric Ledger** (top/bottom hairline borders, vertical `1px` cell dividers). |
| Full-card red/green background color washes | Neutral `.ab-card` (`background: var(--bg)`) signaled solely by a `3px` top accent rule (`.highlight-good` / `.highlight-bad`). |
| Rainbow/stoplight CSS gradient bars | `.scale-track` > `.scale-ruler` **Precision Axis** (hatched negative zone, accented positive range, solid threshold segment, crisp vertical `.scale-tick` markers). |
| Zebra-striped or heavily boxed data tables | `.table-wrap` **Booktabs Spec Table** (`1.5px solid var(--rule-heavy)` top/bottom rules, transparent header, subtle row hairlines; `swiss` explicitly uses full grid borders). |
| Heavy bordered "ransom-note" inline `<code>` pills | Restrained `color-mix(in srgb, var(--bg-subtle) 78%, transparent)` background with zero border (`tufte` removes background entirely and tints `color: var(--accent)`). |

---

## 5. Implementation Modes: Single-Theme vs. Multi-Theme Switcher Protocol

### Mode A: Single Fixed Style (Most Documentation & Spec Pages)

Use Mode A when a document has a clear domain identity (e.g., an API spec in `swiss` or a math whitepaper in `tufte`):

1. Set `<html lang="en" data-design="<id>">` on the root element.
2. Put that style's **50 custom properties** directly inside `:root` (or `html[data-design="<id>"]`).
3. Include the style's **Mandatory Structural CSS Overrides** from Section 2.
4. Load only that style's minimal Google Fonts `<link>` snippet from Section 3.
5. Omit `.design-dock`, `.design-trigger-btn`, `body { padding-bottom: 5.5rem }`, and switcher JS.

### Mode B: Interactive Multi-Style Switcher (Flagships, Templates & Design Reviews)

Use Mode B when presenting an interactive showcase or allowing readers to choose light/dark modes on the fly:

1. **CSS Scoping:** Define `flexoki` on `:root, html[data-design="flexoki"]`, followed by `html[data-design="swiss"]`, `html[data-design="ft"]`, `html[data-design="tufte"]`, `html[data-design="everforest"]`, `html[data-design="oxide"]`, and `html[data-design="kanagawa"]`, plus all `html[data-design="..."]` structural overrides. Reserve `padding-bottom: 5.5rem` on `body` so the dock never covers footer content.
2. **UI Chrome:**
   - Topbar trigger `#designDockToggle` (`.design-trigger-btn` with `.swatch-dot` + `#activeDesignLabel`) to reopen or toggle the dock.
   - Floating bottom dock `aside.design-dock#designDock` (`position: fixed; bottom: 14px; left: 50%; transform: translateX(-50%); z-index: 90; background: rgba(20, 20, 19, 0.93); backdrop-filter: blur(12px)`) with a `.dock-meta` description/close header and `.dock-buttons` chips (`1`–`7`). Toggle visibility via `.design-dock.hidden`.
3. **Boot Resolution & Persistence (`initDesignSwitcher`):**
   - Resolve initial design in priority order: `?design=<id>` URL query param → `localStorage.getItem(...)` → default `'flexoki'`.
   - Persist explicit switches to `localStorage` and `window.history.replaceState` (`?design=<id>`).
   - Bind keys `1`–`7` on `window` `keydown`, ignoring modifier chords (`e.metaKey || e.ctrlKey || e.altKey`) and text inputs (`input`, `textarea`, `select`).
4. **Mandatory SVG / Geometry Re-Measurement Hook:**
   Because switching styles changes body font size (`16px`–`19.5px`), line-height, and glyph widths (`IBM Plex Sans` vs. `Crimson Pro`), any JS widget using `getBoundingClientRect()` or dynamic SVG coordinates **must** re-render inside `requestAnimationFrame()` inside `applyDesign()` **and** again after `document.fonts.ready` resolves.
