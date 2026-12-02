"""Summaries and figures from the benchmark CSVs."""

from __future__ import annotations

import logging
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

from dfbench.config import Settings  # noqa: E402

log = logging.getLogger(__name__)

# Fixed engine -> colour mapping (validated categorical slots 1-3). Colour follows the engine.
ENGINE_COLORS = {"datafusion": "#257de0", "spark": "#f47230", "comet": "#00b894"}
ENGINE_LABELS = {"datafusion": "DataFusion", "spark": "Spark", "comet": "Spark + Comet"}
ENGINE_ORDER = ["datafusion", "spark", "comet"]
TEXT, GRID = "#191919", "#e5e5e5"
GB = 1024**3


def load(settings: Settings, workload: str) -> pd.DataFrame:
    """Load all CSVs for one workload at the configured scale factor.

    Args:
        settings: Benchmark settings.
        workload: ``"tpch"`` or ``"lakehouse"``.

    Returns:
        Concatenated measurements (empty frame if none).
    """
    files = sorted(settings.results_dir.glob(f"{workload}_*_sf{settings.scale_factor}.csv"))
    if not files:
        return pd.DataFrame()
    return pd.concat([pd.read_csv(f) for f in files], ignore_index=True)


def summarize(df: pd.DataFrame) -> pd.DataFrame:
    """Median time, peak memory and shuffle bytes per (engine, item), excluding warm-ups.

    Args:
        df: Raw measurements.

    Returns:
        One row per engine and item.
    """
    ok = df[(~df["is_warmup"]) & (df["status"] == "ok")]
    g = ok.groupby(["engine", "item"])
    out = g.agg(
        median_s=("elapsed_s", "median"),
        min_s=("elapsed_s", "min"),
        max_s=("elapsed_s", "max"),
        runs=("elapsed_s", "size"),
        peak_gb=("peak_rss_bytes", lambda s: s.max() / GB),
        peak_delta_gb=(
            "peak_rss_bytes",
            lambda s: (s - ok.loc[s.index, "baseline_rss_bytes"]).max() / GB,
        ),
        shuffle_gb=("shuffle_bytes", lambda s: s.median() / GB),
        rows=("rows", "max"),
    )
    failures = df[df["status"] != "ok"].groupby(["engine", "item"]).size().rename("failures")
    return out.join(failures, how="outer").fillna({"failures": 0}).reset_index()


def _style(ax: plt.Axes) -> None:
    """Recessive grid and axes.

    Args:
        ax: Axes to style.
    """
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color("#9c9c9c")
    ax.tick_params(colors=TEXT, labelsize=9)


def grouped_bars(
    summary: pd.DataFrame, value: str, ylabel: str, title: str, path: Path, log_y: bool = False
) -> None:
    """Grouped bar chart: one group per item, one bar per engine.

    Args:
        summary: Output of :func:`summarize`.
        value: Column to plot.
        ylabel: Y-axis label (with unit).
        title: Chart title.
        path: Output PNG path.
        log_y: Use a log scale (query times span orders of magnitude).
    """
    wide = summary.pivot(index="item", columns="engine", values=value)
    engines = [e for e in ENGINE_ORDER if e in wide.columns]
    n = len(engines)
    width = 0.8 / max(n, 1)
    fig, ax = plt.subplots(figsize=(min(16, max(8, 0.22 * len(wide) * n)), 4.5), dpi=150)
    for i, e in enumerate(engines):
        xs = [x + (i - (n - 1) / 2) * width for x in range(len(wide))]
        ax.bar(xs, wide[e], width=width * 0.92, color=ENGINE_COLORS[e], label=ENGINE_LABELS[e])
    ax.set_xticks(range(len(wide)))
    ax.set_xticklabels(wide.index, rotation=45 if len(wide) > 12 else 30, ha="right")
    if log_y:
        ax.set_yscale("log")
    ax.set_ylabel(ylabel, color=TEXT)
    ax.set_title(title, color=TEXT, loc="left", fontsize=12)
    ax.legend(frameon=False, ncols=n, loc="upper left", bbox_to_anchor=(0, -0.22))
    _style(ax)
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def shuffle_scatter(summary: pd.DataFrame, path: Path) -> pd.DataFrame | None:
    """Scatter of Spark shuffle volume vs DataFusion speed-up over Spark, per TPC-H query.

    This is the direct test of the proposal's prediction: if shuffle is the main cost,
    speed-up should grow with shuffle bytes.

    Args:
        summary: TPC-H summary.
        path: Output PNG path.

    Returns:
        The per-query frame used for the plot (or ``None`` if data is missing).
    """
    wide = summary.pivot(index="item", columns="engine", values="median_s")
    if not {"spark", "datafusion"} <= set(wide.columns):
        return None
    shuffle = summary[summary.engine == "spark"].set_index("item")["shuffle_gb"]
    d = pd.DataFrame(
        {"shuffle_gb": shuffle, "speedup": wide["spark"] / wide["datafusion"]}
    ).dropna()
    fig, ax = plt.subplots(figsize=(7, 4.5), dpi=150)
    ax.scatter(
        d.shuffle_gb,
        d.speedup,
        s=40,
        color=ENGINE_COLORS["datafusion"],
        edgecolor="white",
        linewidth=1.5,
        zorder=3,
    )
    for q, r in d.nlargest(5, "speedup").iterrows():
        ax.annotate(
            q,
            (r.shuffle_gb, r.speedup),
            xytext=(5, 4),
            textcoords="offset points",
            fontsize=8,
            color=TEXT,
        )
    ax.axhline(1.0, color="#9c9c9c", linewidth=1, linestyle="--")
    ax.set_xlabel("Spark shuffle write per query (GB)", color=TEXT)
    ax.set_ylabel("DataFusion speed-up over Spark (×)", color=TEXT)
    ax.set_title(
        "Does DataFusion's advantage grow with shuffle volume?", color=TEXT, loc="left", fontsize=12
    )
    _style(ax)
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)
    return d


def report(settings: Settings) -> Path:
    """Write summary tables and figures for the configured scale factor.

    Args:
        settings: Benchmark settings.

    Returns:
        Path of the generated Markdown summary.
    """
    sf = settings.scale_factor
    fig_dir = settings.results_dir / "figures"
    fig_dir.mkdir(parents=True, exist_ok=True)
    lines = [f"# Results at SF{sf}\n"]

    for env in sorted(settings.results_dir.glob(f"env_*_sf{sf}.txt")):
        lines.append(f"- `{env.stem}`: {env.read_text().strip()}")
    lines.append("")

    for workload, title in (("tpch", "TPC-H queries"), ("lakehouse", "Lakehouse build")):
        df = load(settings, workload)
        if df.empty:
            continue
        s = summarize(df)
        s.to_csv(settings.results_dir / f"summary_{workload}_sf{sf}.csv", index=False)
        grouped_bars(
            s,
            "median_s",
            "Median wall time (s, log)",
            f"{title}: runtime, SF{sf}",
            fig_dir / f"{workload}_runtime_sf{sf}.png",
            log_y=True,
        )
        grouped_bars(
            s,
            "peak_gb",
            "Peak RSS (GB)",
            f"{title}: peak memory, SF{sf}",
            fig_dir / f"{workload}_memory_sf{sf}.png",
        )

        wide_t = s.pivot(index="item", columns="engine", values="median_s")
        wide_m = s.pivot(index="item", columns="engine", values="peak_gb")
        engines = [e for e in ENGINE_ORDER if e in wide_t.columns]
        table = pd.DataFrame(index=wide_t.index)
        for e in engines:
            table[f"{ENGINE_LABELS[e]} s"] = wide_t[e].round(3)
        for e in engines:
            table[f"{ENGINE_LABELS[e]} GB"] = wide_m[e].round(2)
        if {"spark", "datafusion"} <= set(engines):
            table["DF speed-up vs Spark"] = (wide_t["spark"] / wide_t["datafusion"]).round(2)
        if {"spark", "comet"} <= set(engines):
            table["Comet speed-up vs Spark"] = (wide_t["spark"] / wide_t["comet"]).round(2)
        lines += [f"## {title}\n", table.to_markdown(), ""]
        totals = wide_t[engines].sum().round(2)
        lines += [
            "Total median time: " + ", ".join(f"{ENGINE_LABELS[e]} {totals[e]} s" for e in engines),
            "",
        ]
        fails = s[s.failures > 0]
        if not fails.empty:
            lines += [
                "**Failures:**",
                fails[["engine", "item", "failures"]].to_markdown(index=False),
                "",
            ]
        lines += [
            f"![runtime](figures/{workload}_runtime_sf{sf}.png)",
            f"![memory](figures/{workload}_memory_sf{sf}.png)",
            "",
        ]

        if workload == "tpch":
            d = shuffle_scatter(s, fig_dir / f"tpch_shuffle_vs_speedup_sf{sf}.png")
            if d is not None and len(d) > 2:
                rho = d.shuffle_gb.rank().corr(d.speedup.rank())  # Spearman, no scipy
                lines += [
                    "## Prediction check\n",
                    f"Spearman correlation between Spark shuffle GB and DataFusion speed-up: "
                    f"**{rho:.2f}** (n={len(d)}).",
                    "",
                    f"![shuffle](figures/tpch_shuffle_vs_speedup_sf{sf}.png)",
                    "",
                ]

    out = settings.results_dir / f"summary_sf{sf}.md"
    out.write_text("\n".join(lines))
    return out
