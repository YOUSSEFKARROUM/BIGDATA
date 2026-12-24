"""Évaluation, étape 1 : génère des heures de trafic simulé en temps accéléré.

Réutilise le simulateur (mêmes navires, mêmes scénarios) sans Kafka, et écrit dans OUT_DIR :
- positions.parquet : positions émises (celles des navires en route sont réduites à 1 par minute) ;
- truth.json : vérité terrain (rencontres, coupures et trajectoires anormales simulées).
Le nettoyage n'est pas évalué ici : aucun défaut n'est injecté.
"""

from __future__ import annotations

import json
import os
import random
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from darkfleet import odd_behaviour
from darkfleet import simulator as sim

HOURS = float(os.environ.get("EVAL_HOURS", "24"))
N_SHIPS = int(os.environ.get("EVAL_SHIPS", "60"))
N_PAIRS = int(os.environ.get("EVAL_PAIRS", "8"))
DARK_SHARE = 0.5
DARK_RATE = 0.1
ODD_RATE = float(os.environ.get("EVAL_ODD_RATE", "0"))
ODD_KINDS = tuple(os.environ.get("EVAL_ODD_KINDS", ",".join(odd_behaviour.KINDS)).split(","))
SEED = int(os.environ.get("EVAL_SEED", "42"))
T0 = 1_767_225_600.0             # 2026-01-01 00:00 UTC
STEP_S = 10.0
MOVING_REPORT_S = 60.0
OUT_DIR = Path(os.environ.get("OUT_DIR", "/data/eval"))
FIELDS = ("mmsi", "ts_ms", "lat", "lon", "sog", "nav_status", "ship_name", "ship_type")


def main() -> None:
    rng = random.Random(SEED)
    fleet = sim.make_fleet(N_SHIPS, rng)
    pairs = sim.make_rendezvous_pairs(N_PAIRS, rng, first_index=N_SHIPS)
    fleet += [ship for pair in pairs for ship in (pair.a, pair.b)]
    columns: dict[str, list] = {name: [] for name in FIELDS}
    meetings, dark, odd_list = [], [], []
    for tick in range(int(HOURS * 3600 / STEP_S)):
        now = T0 + tick * STEP_S
        for pair in pairs:
            if sim.advance_pair(pair, STEP_S, rng, DARK_SHARE) == "start":
                meetings.append({"a": min(pair.a.mmsi, pair.b.mmsi), "b": max(pair.a.mmsi, pair.b.mmsi),
                                 "start_ms": int(now * 1000), "minutes": pair.transfer_left / 60,
                                 "dark": pair.dark_b})
                if pair.dark_b:
                    pair.b.dark_from, pair.b.dark_until = now + 360, now + pair.transfer_left + 600
        for ship in fleet:
            if ship.behaviour != "rendezvous":
                sim._advance(ship, STEP_S, rng)
            if sim.maybe_go_dark(ship, now, STEP_S, rng, DARK_RATE):
                dark.append({"mmsi": ship.mmsi, "start_ms": int(now * 1000),
                             "minutes": (ship.dark_until - now) / 60})
            odd_behaviour.stop_if_over(ship, now)
            odd = odd_behaviour.maybe_start(ship, now, STEP_S, rng, ODD_RATE, ODD_KINDS)
            if odd:
                odd_list.append({"mmsi": ship.mmsi, "kind": odd.kind, "start_ms": int(now * 1000),
                                 "end_ms": int(odd.until * 1000), "lat": ship.lat, "lon": ship.lon})
            if ship.dark_from <= now < ship.dark_until or now < ship.next_report:
                continue
            lat, lon = odd_behaviour.reported_position(ship)
            row = (ship.mmsi, int(now * 1000), lat, lon, round(ship.sog, 1),
                   1 if ship.behaviour == "anchored" else 0, ship.name, ship.ship_type)
            for name, value in zip(FIELDS, row):
                columns[name].append(value)
            ship.next_report = now + (MOVING_REPORT_S if ship.sog > 4 else ship.report_interval())
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table(columns), OUT_DIR / "positions.parquet")
    (OUT_DIR / "truth.json").write_text(json.dumps(
        {"end_ms": int((T0 + HOURS * 3600) * 1000), "meetings": meetings, "dark": dark, "odd": odd_list}))
    print(f"{len(columns['mmsi'])} positions, {len(meetings)} rencontres, {len(dark)} coupures en transit, "
          f"{len(odd_list)} trajectoires anormales")


if __name__ == "__main__":
    main()