"""Évaluation du détecteur [4] : trafic simulé avec trajectoires anormales → code de production → taux.

Le modèle doit avoir été entraîné sur un AUTRE tirage (EVAL_SEED différent) ou sur le trafic réel.
Refuse toute base dont le nom ne finit pas par « _eval » (la table anomaly_events y est vidée).
"""

from __future__ import annotations

import json
import os
from collections import Counter, defaultdict
from pathlib import Path

from darkfleet_spark import anomaly_sink, forest
from darkfleet_spark.sinks import DbConfig
from ml.train_forest import from_eval, ship_events

DATA = Path(os.environ.get("OUT_DIR", "/data/eval"))
LATE_MS = 35 * 60_000                 # une fenêtre peut contenir l'anomalie jusqu'à 30 min après sa fin
HOURS_PER_MS = 1 / 3_600_000


def main() -> None:
    db = DbConfig.from_env()
    if not db.name.endswith("_eval"):
        raise SystemExit("Refus : DB_NAME doit finir par _eval (la table est vidée)")
    truth = json.loads((DATA / "truth.json").read_text())["odd"]
    df = from_eval(DATA / "positions.parquet")
    model = forest.load()
    events = [e for found in ship_events(df).values() for e in found]
    unusual, scored = forest.score_windows(model, [e for e in events if e["kind"] == "fenetre"])
    with db.connect() as conn:
        conn.execute("TRUNCATE anomaly_events")
        anomaly_sink.write(conn, [e for e in events if e["kind"] == "saut"] + unusual)
        found = conn.execute("""SELECT mmsi, extract(epoch FROM start_ts) * 1000, extract(epoch FROM end_ts) * 1000,
                                       verdict, reason, ship_name FROM anomalies""").fetchall()

    used, per_kind = set(), defaultdict(Counter)
    for t in truth:
        hits = [i for i, f in enumerate(found) if f[0] == t["mmsi"]
                and float(f[1]) <= t["end_ms"] + LATE_MS and float(f[2]) >= t["start_ms"]]
        used.update(hits)
        verdicts = sorted({found[i][3] for i in hits}) or ["non détectée"]
        per_kind[t["kind"]][" + ".join(verdicts)] += 1
    for kind, counts in sorted(per_kind.items()):
        print(f"{kind:9} {sum(counts.values()):3} simulées -> {dict(counts)}")
    false = [f for i, f in enumerate(found) if i not in used]
    ship_hours = sum(g.ts_ms.max() - g.ts_ms.min() for _, g in df.groupby("mmsi")) * HOURS_PER_MS
    print(f"Fenêtres notées : {scored}, au-dessus du seuil : {len(unusual)}")
    print(f"Sans cause simulée : {len(false)} en {ship_hours:.0f} heures-navire "
          f"{dict(Counter((f[3], (f[5] or '').split()[1]) for f in false))}")


if __name__ == "__main__":
    main()
