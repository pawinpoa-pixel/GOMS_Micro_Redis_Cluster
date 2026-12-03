"""Draws the experiment charts as SVG, from the CSV files next to this script.

    python3 docs/experiments/plot.py

Standard library only, so nothing needs installing. The charts follow the
reader's light or dark setting.
"""

import csv
import math
from pathlib import Path

HERE = Path(__file__).parent

STYLE = """<style>
  svg { --surface: #ffffff; --text: #191919; --muted: #666666; --grid: #e6e6e6;
        --axis: #b3b3b3; --s1: #257de0; --s2: #f47230; --s3: #00b894; --ref: #8c8c8c; }
  @media (prefers-color-scheme: dark) {
    svg { --surface: #191919; --text: #efefef; --muted: #9c9c9c; --grid: #333333;
          --axis: #5c5c5c; --s1: #338ced; --s2: #e76624; --s3: #00a888; --ref: #8c8c8c; }
  }
  .bg { fill: var(--surface); }
  text { font-family: -apple-system, "Segoe UI", Helvetica, Arial, sans-serif; fill: var(--text); }
  .tick, .axis-label { fill: var(--muted); font-size: 12px; }
  .label { font-size: 12px; }
  .legend { font-size: 12px; }
  .grid { stroke: var(--grid); stroke-width: 1; }
  .axis { stroke: var(--axis); stroke-width: 1; }
  .line { fill: none; stroke-width: 2; stroke-linejoin: round; stroke-linecap: round; }
  .ref { fill: none; stroke: var(--ref); stroke-width: 1.5; stroke-dasharray: 5 4; }
  .dot { stroke: var(--surface); stroke-width: 2; }
  .s1 { stroke: var(--s1); } .f1 { fill: var(--s1); }
  .s2 { stroke: var(--s2); } .f2 { fill: var(--s2); }
  .s3 { stroke: var(--s3); } .f3 { fill: var(--s3); }
</style>"""

W, H = 640, 380
LEFT, RIGHT, TOP, BOTTOM = 64, 150, 70, 52


def read(name):
    with open(HERE / name, newline="") as f:
        return list(csv.DictReader(f))


class Chart:
    """One plot area: maps data to pixels and collects SVG elements."""

    def __init__(self, title, x_range, y_range):
        self.x0, self.x1 = x_range
        self.y0, self.y1 = y_range
        self.parts = [f'<rect class="bg" width="{W}" height="{H}"/>']
        self.title = title

    def x(self, v):
        return LEFT + (v - self.x0) / (self.x1 - self.x0) * (W - LEFT - RIGHT)

    def y(self, v):
        return H - BOTTOM - (v - self.y0) / (self.y1 - self.y0) * (H - TOP - BOTTOM)

    def axes(self, x_ticks, y_ticks, x_label, y_label):
        for value, text in y_ticks:
            y = self.y(value)
            self.parts.append(f'<line class="grid" x1="{LEFT}" x2="{W - RIGHT}" y1="{y:.1f}" y2="{y:.1f}"/>')
            self.parts.append(f'<text class="tick" x="{LEFT - 8}" y="{y + 4:.1f}" text-anchor="end">{text}</text>')
        base = H - BOTTOM
        self.parts.append(f'<line class="axis" x1="{LEFT}" x2="{W - RIGHT}" y1="{base}" y2="{base}"/>')
        for value, text in x_ticks:
            x = self.x(value)
            self.parts.append(f'<text class="tick" x="{x:.1f}" y="{base + 18}" text-anchor="middle">{text}</text>')
        self.parts.append(
            f'<text class="axis-label" x="{(LEFT + W - RIGHT) / 2}" y="{H - 12}" text-anchor="middle">{x_label}</text>'
        )
        self.parts.append(f'<text class="axis-label" x="{LEFT - 8}" y="{TOP - 18}" text-anchor="start">{y_label}</text>')

    def legend(self, entries):
        """entries: (css class suffix or 'ref', text). One row above the plot."""
        x = LEFT
        for kind, text in entries:
            y = 18
            if kind == "ref":
                self.parts.append(f'<line class="ref" x1="{x}" x2="{x + 18}" y1="{y}" y2="{y}"/>')
            else:
                self.parts.append(f'<line class="line s{kind}" x1="{x}" x2="{x + 18}" y1="{y}" y2="{y}"/>')
            self.parts.append(f'<text class="legend" x="{x + 24}" y="{y + 4}">{text}</text>')
            x += 24 + 6.6 * len(text) + 20

    def series(self, n, points, label, label_dy=0):
        path = " ".join(f"{'M' if i == 0 else 'L'}{self.x(a):.1f},{self.y(b):.1f}" for i, (a, b) in enumerate(points))
        self.parts.append(f'<path class="line s{n}" d="{path}"/>')
        for a, b in points:
            self.parts.append(f'<circle class="dot f{n}" cx="{self.x(a):.1f}" cy="{self.y(b):.1f}" r="4"/>')
        a, b = points[-1]
        self.parts.append(
            f'<text class="label" x="{self.x(a) + 10:.1f}" y="{self.y(b) + 4 + label_dy:.1f}">{label}</text>'
        )

    def reference(self, points, label=None, label_dy=0):
        path = " ".join(f"{'M' if i == 0 else 'L'}{self.x(a):.1f},{self.y(b):.1f}" for i, (a, b) in enumerate(points))
        self.parts.append(f'<path class="ref" d="{path}"/>')
        if label:
            a, b = points[-1]
            self.parts.append(
                f'<text class="tick" x="{self.x(a) + 10:.1f}" y="{self.y(b) + 4 + label_dy:.1f}">{label}</text>'
            )

    def save(self, name):
        svg = (
            f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" '
            f'role="img" aria-label="{self.title}">\n<title>{self.title}</title>\n{STYLE}\n'
            + "\n".join(self.parts)
            + "\n</svg>\n"
        )
        (HERE / name).write_text(svg)
        print(f"wrote {HERE / name}")


def balance():
    rows = read("balance.csv")
    chart = Chart("Fullest node's share of keys, relative to the average", (0, 3), (0.8, 3.2))
    chart.axes(
        [(i, f"{10 ** i:,}") for i in range(4)],
        [(v, f"{v:.1f}×") for v in (1.0, 1.5, 2.0, 2.5, 3.0)],
        "virtual nodes per storage node (log scale)",
        "fullest node ÷ average (1.0× is perfect)",
    )
    chart.reference([(0, 1.0), (3, 1.0)])
    names = {"3": "3 nodes", "5": "5 nodes", "10": "10 nodes"}
    chart.legend([("1", "3 nodes"), ("2", "5 nodes"), ("3", "10 nodes"), ("ref", "perfect balance")])
    # Labels at 1,000 vnodes sit close together, so spread them a little.
    offsets = {"3": 8, "5": -2, "10": -12}
    for n, count in enumerate(["3", "5", "10"], start=1):
        points = [
            (math.log10(int(r["vnodes"])), float(r["max_over_avg_mean"])) for r in rows if r["nodes"] == count
        ]
        chart.series(n, points, names[count], offsets[count])
    chart.save("balance.svg")


def movement():
    rows = [r for r in read("movement.csv") if r["change"] == "add"]
    chart = Chart("Share of keys that move when a node is added", (2, 10), (0, 100))
    chart.axes(
        [(n, str(n)) for n in range(2, 11)],
        [(v, f"{v}%") for v in (0, 25, 50, 75, 100)],
        "storage nodes before the new one is added",
        "keys that move",
    )
    chart.legend([("1", "consistent hashing (this cluster)"), ("2", "hash mod N"), ("ref", "ideal: 1/(N+1)")])
    pick = lambda key: [(int(r["nodes_before"]), 100 * float(r[key])) for r in rows]
    chart.reference(pick("ideal"))
    chart.series(2, pick("mod_n"), "hash mod N")
    chart.series(1, pick("ring"), "this cluster")
    chart.save("movement.svg")


if __name__ == "__main__":
    balance()
    movement()
