"""Draws the benchmark charts for the build guide as plain SVG (no third-party libraries).

Usage: python scripts/charts.py   (writes docs/guide/images/*.svg)
The numbers are the measured results recorded in docs/benchmarks.md.
"""
import pathlib

OUT = pathlib.Path(__file__).resolve().parent.parent / "docs" / "guide" / "images"
INK, MUTED, GRID = "#1c2230", "#667085", "#e4e7ec"
BLUE, GREY, RED = "#2f6fed", "#b8c0cc", "#d92d20"


def bar_chart(name, title, unit, bars, target=None, target_label="target", log=False):
    """Horizontal bar chart: bars = [(label, value, colour)]."""
    import math

    width, left, right, row = 760, 230, 120, 46
    height = 70 + row * len(bars) + 40
    vmax = max(v for _, v, _ in bars + ([("t", target, "")] if target else []))
    scale = (lambda v: math.log10(max(v, 1)) / math.log10(vmax * 1.15)) if log else (lambda v: v / (vmax * 1.15))
    plot = width - left - right
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}" font-family="Segoe UI, Arial, sans-serif">',
        f'<rect width="100%" height="100%" fill="white"/>',
        f'<text x="20" y="30" font-size="17" font-weight="600" fill="{INK}">{title}</text>',
        f'<text x="20" y="50" font-size="12" fill="{MUTED}">{unit}{" (log scale)" if log else ""}</text>',
    ]
    for i, (label, value, colour) in enumerate(bars):
        y = 70 + i * row
        w = max(2, scale(value) * plot)
        parts.append(f'<text x="{left - 10}" y="{y + 22}" font-size="13" text-anchor="end" fill="{INK}">{label}</text>')
        parts.append(f'<rect x="{left}" y="{y + 6}" width="{w:.1f}" height="24" rx="3" fill="{colour}"/>')
        text = f"{value:,.2f}" if value < 100 else f"{value:,.0f}"
        parts.append(f'<text x="{left + w + 8:.1f}" y="{y + 23}" font-size="13" fill="{INK}">{text}</text>')
    if target:
        x = left + scale(target) * plot
        bottom = 70 + row * len(bars)
        parts.append(f'<line x1="{x:.1f}" y1="62" x2="{x:.1f}" y2="{bottom}" stroke="{RED}" stroke-width="2" stroke-dasharray="6 4"/>')
        parts.append(f'<text x="{x:.1f}" y="{bottom + 18}" font-size="12" text-anchor="middle" fill="{RED}">{target_label}</text>')
    parts.append("</svg>")
    (OUT / f"{name}.svg").write_text("\n".join(parts), encoding="utf-8")


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    bar_chart(
        "chart-single-node",
        "Single-node throughput (JMH, 100-byte values)",
        "operations per second",
        [
            ("writes, fsync every 5 ms", 219_005, BLUE),
            ("writes, no fsync", 231_514, BLUE),
            ("reads, key exists (4 thr)", 1_472_019, BLUE),
            ("reads, key missing (4 thr)", 5_861_853, GREY),
        ],
        target=50_000,
        target_label="write target 50k",
        log=True,
    )
    bar_chart(
        "chart-cluster-latency",
        "3-node cluster latency, workload A (32 clients, fsync on)",
        "milliseconds",
        [
            ("writes p50", 3.94, GREY),
            ("writes p95", 8.27, GREY),
            ("writes p99", 14.62, BLUE),
            ("reads p50", 3.46, GREY),
            ("reads p95", 7.88, GREY),
            ("reads p99", 14.36, BLUE),
        ],
        target=20,
        target_label="p99 target 20 ms",
    )
    bar_chart(
        "chart-failover",
        "Leader failover: longest write gap on shard 0",
        "milliseconds (kill the shard leader under load)",
        [("round 1", 362, BLUE), ("round 2", 325, BLUE), ("round 3", 726, BLUE)],
        target=1000,
        target_label="target 1 s",
    )
    bar_chart(
        "chart-ring",
        "Keys per shard, 1,000,000 keys, 4 shards",
        "keys (std dev 3.74% with 128 virtual nodes, 106.62% with 1)",
        [
            ("128 vnodes: shard 0", 233_911, BLUE),
            ("128 vnodes: shard 1", 253_862, BLUE),
            ("128 vnodes: shard 2", 255_489, BLUE),
            ("128 vnodes: shard 3", 256_738, BLUE),
            ("1 vnode: shard 0", 691_999, GREY),
            ("1 vnode: shard 1", 69_272, GREY),
            ("1 vnode: shard 2", 14_384, GREY),
            ("1 vnode: shard 3", 224_345, GREY),
        ],
        target=250_000,
        target_label="perfectly even",
    )
    print("charts written to", OUT)


if __name__ == "__main__":
    main()
