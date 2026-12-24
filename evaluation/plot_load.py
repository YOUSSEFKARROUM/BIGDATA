"""Courbes et tableau du test de charge, à partir de data/load/<label>/ (voir load_test.py).

    python evaluation/plot_load.py avant apres --saturation saturation
"""

from __future__ import annotations

import argparse
import csv
import json
import statistics
from bisect import bisect_left
from dataclasses import dataclass
from datetime import datetime
from itertools import accumulate
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

DATA = Path(__file__).resolve().parents[1] / "data" / "load"
INK, MUTED, GRID = "#191919", "#666666", "#e6e6e6"
COLORS = ["#257de0", "#f47230"]              # une couleur par version du code
NAMES = {"avant": "avant optimisation", "apres": "après optimisation"}
BURST_FACTOR, BURST_MARGIN_S = 10, 5        # rafale : 10 fois le débit habituel
QUERIES = {"clean_enrich": "Nettoyage", "gaps": "Coupures", "encounters": "Rencontres", "anomalies": "Anomalies"}


@dataclass(frozen=True)
class Run:
    label: str
    phases: list[tuple[float, float, float]]          # (vitesse, début, fin) en s depuis le début
    seconds: list[int]
    sent: list[int]                                   # positions envoyées par seconde
    batches: dict[str, list[tuple[float, float, int]]]   # requête → (début, fin, position lue)
    drained: bool

    @property
    def cumulated(self) -> list[int]:
        return list(accumulate(self.sent))


def load(label: str) -> Run:
    folder = DATA / label
    raw = json.loads((folder / "run.json").read_text(encoding="utf-8"))
    with (folder / "sent.csv").open(encoding="utf-8") as lines:
        counts = {int(r["second"]): int(r["messages"]) for r in csv.DictReader(lines) if r["topic"] == "ais.raw"}
    origin, last = min(counts), max(counts)
    phases, start = [], 0.0
    for part in raw["plan"].split(","):
        speed, _, wall = part.partition("x")
        phases.append((float(speed), start, start + float(wall)))
        start += float(wall)
    batches: dict[str, list[tuple[float, float, int]]] = {name: [] for name in QUERIES}
    for p in raw["batches"]:
        if p["query"] in batches:
            began = datetime.fromisoformat(p["started"].replace("Z", "+00:00")).timestamp() - origin
            batches[p["query"]].append((began, began + p["durations_ms"]["triggerExecution"] / 1000, p["read"]))
    return Run(label, phases, list(range(last - origin + 1)), [counts.get(s, 0) for s in range(origin, last + 1)],
               {name: sorted(rows) for name, rows in batches.items()}, raw["drained"])


def latency(run: Run, query: str) -> list[float | None]:
    """Pour chaque seconde d'envoi : délai jusqu'à la fin du lot qui a lu le dernier message envoyé.
    Les détecteurs lisent ais.clean : leur position est ramenée à celle du topic d'entrée."""
    rows, total = run.batches[query], run.cumulated[-1]
    reads = [row[2] for row in rows]
    scale = total / max(reads) if reads and run.drained else 1.0
    reads = [read * scale + 0.5 for read in reads]
    out: list[float | None] = []
    for second, count, sent in zip(run.seconds, run.cumulated, run.sent):
        if not sent:                                  # rien envoyé (panne réseau rejouée) : rien à mesurer
            out.append(None)
            continue
        i = bisect_left(reads, count)
        out.append(rows[i][1] - (second + 1) if i < len(rows) else None)
    return out


def capacity(run: Run) -> str:
    """Débit soutenu par chaque requête pendant l'absorption du dernier palier (test de saturation)."""
    # Le replay met 2 à 3 s à envoyer son premier message : on repère la rafale dans les envois.
    usual = statistics.median(run.sent[:int(run.phases[-1][1]) - BURST_MARGIN_S])
    burst = next(s for s in run.seconds if run.sent[s] > BURST_FACTOR * usual)
    before = run.cumulated[burst - 1]
    lines = ["| Requête | Positions absorbées | Temps pour tout traiter | Débit soutenu |", "|---|---|---|---|"]
    for query, name in QUERIES.items():
        final = run.batches[query][-1][2]
        rows = run.cumulated[-1] - before
        done = next(end for _, end, read in run.batches[query] if read == final) - burst
        lines.append(f"| {name} | {rows} | {done:.0f} s | {rows / done:.0f} positions/s |")
    return "\n".join(lines) + "\n"


def _median(values: list[float]) -> float | None:
    return round(statistics.median(values), 1) if values else None


def table(runs: list[Run]) -> str:
    lines = ["| Version | Vitesse | Positions/s | Délai nettoyage (médiane / max) | Délai coupures | Délai rencontres | Délai anomalies |",
             "|---|---|---|---|---|---|---|"]
    for run in runs:
        delays = {query: latency(run, query) for query in QUERIES}
        for speed, start, end in run.phases:
            window = [s for s in run.seconds if start <= s < end and run.sent[s]]
            if not window:
                continue
            rate = sum(run.sent[s] for s in window) / len(window)
            cells = []
            for query in QUERIES:
                values = [delays[query][s] for s in window]
                known = [v for v in values if v is not None]
                cells.append("non traité" if len(known) < len(values) else f"{_median(known):.0f} / {max(known):.0f} s")
            lines.append(f"| {NAMES.get(run.label, run.label)} | x{speed:g} | {rate:.0f} | " + " | ".join(cells) + " |")
    return "\n".join(lines) + "\n"


def _style(ax, title: str, ylabel: str) -> None:
    ax.set_title(title, loc="left", fontsize=11, color=INK, pad=22)
    ax.set_ylabel(ylabel, color=MUTED, fontsize=9)
    ax.tick_params(colors=MUTED, labelsize=9, length=0)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.set_ylim(bottom=0)


def _phases(ax, run: Run) -> None:
    for speed, start, end in run.phases:
        if start:
            ax.axvline(start, color=GRID, linewidth=0.8, zorder=0)
        ax.annotate(f"x{speed:g}", ((start + end) / 2, 1.02), xycoords=("data", "axes fraction"), ha="center",
                    color=MUTED, fontsize=9)
    ax.set_xlim(0, run.phases[-1][2])


def plot_latency(runs: list[Run], out: Path) -> None:
    fig, axes = plt.subplots(2, 2, figsize=(10, 7), sharex=True)
    for ax, (query, name) in zip(axes.flat, QUERIES.items()):
        for color, run in zip(COLORS, runs):
            values = [float("nan") if v is None else v for v in latency(run, query)]
            ax.plot(run.seconds, values, color=color, linewidth=2, label=NAMES.get(run.label, run.label),
                    solid_capstyle="round")
        _style(ax, name, "délai (s)")
        _phases(ax, runs[0])
    for ax in axes[1]:
        ax.set_xlabel("temps depuis le début du test (s)", color=MUTED, fontsize=9)
    handles, labels = axes[0, 0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper right", frameon=False, ncols=2, fontsize=9, labelcolor=INK)
    fig.suptitle("Délai entre l'envoi d'une position et la fin de son traitement", x=0.01, ha="left", fontsize=13, color=INK)
    fig.tight_layout(rect=(0, 0, 1, 0.97))
    fig.savefig(out / "charge_delai.png", dpi=160)
    plt.close(fig)


def plot_throughput(run: Run, color: str, out: Path) -> None:
    fig, ax = plt.subplots(figsize=(9, 4.2))
    done = run.batches["clean_enrich"]
    ax.plot(run.seconds, run.cumulated, color=MUTED, linewidth=2, label="envoyées dans Kafka")
    ax.step([0] + [row[1] for row in done], [0] + [row[2] for row in done], where="post", color=color, linewidth=2,
            label="nettoyées et enregistrées")
    _style(ax, "Positions cumulées : l'écart entre les deux courbes est le retard (lag)", "positions")
    _phases(ax, run)
    ax.set_xlim(0, max(run.phases[-1][2], done[-1][1]) if done else run.phases[-1][2])
    ax.yaxis.set_major_formatter(lambda value, _: f"{value:,.0f}".replace(",", " "))
    ax.set_xlabel("temps depuis le début du test (s)", color=MUTED, fontsize=9)
    ax.legend(frameon=False, fontsize=9, labelcolor=INK, loc="upper left")
    fig.tight_layout()
    fig.savefig(out / f"charge_debit_{run.label}.png", dpi=160)
    plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("labels", nargs="+")
    parser.add_argument("--saturation", help="label du test de saturation (dernier palier = rafale)")
    parser.add_argument("--out", type=Path, default=Path("rapport/figures"))
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    runs = [load(label) for label in args.labels]
    if len(runs) > len(COLORS):
        raise SystemExit("Deux versions au plus par figure")
    plot_latency(runs, args.out)
    for color, run in zip(COLORS, runs):
        plot_throughput(run, color, args.out)
    text = table(runs)
    if args.saturation:
        burst = load(args.saturation)
        plot_throughput(burst, COLORS[-1], args.out)
        text += "\n" + capacity(burst)
    (args.out / "charge.md").write_text(text, encoding="utf-8")
    print(text)


if __name__ == "__main__":
    main()
