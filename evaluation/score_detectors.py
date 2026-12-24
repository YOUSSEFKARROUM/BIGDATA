"""Évaluation, étape 2 : passe le trafic simulé dans les vrais détecteurs et calcule les taux.

Utilise le code de production : gaps.step + gap_sink.merge, encounters.proximity_pairs +
summarize + encounter_sink.merge. Seuls Kafka et l'exécution en continu ne sont pas couverts.
Refuse de tourner ailleurs que dans une base dont le nom finit par « _eval » (elle est vidée).
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path

import h3
import pandas as pd
from pyspark.sql import SparkSession

from darkfleet_spark import encounter_sink, encounters, gap_sink, gaps, geo, registry
from darkfleet_spark.cleaning import Zone
from darkfleet_spark.sinks import DbConfig

DATA = Path(os.environ.get("OUT_DIR", "/data/eval"))
ZONE = Zone(59.0, 22.5, 60.8, 30.3)
SUSPECT = {"transbordement_suspect", "transbordement_sombre"}
EDGE_MS = 80 * 60_000            # épisodes trop proches de la fin de la simulation : non évalués
GAP_COLS = ("mmsi", "source", "ship_name", "start_ts", "start_lat", "start_lon", "start_sog", "start_port",
            "start_dist_port_nm", "end_ts", "end_lat", "end_lon", "duration_s", "distance_nm", "implied_speed_kn")
OBS_COLS = ("mmsi_a", "mmsi_b", "source", "first_ts", "last_ts", "min_dist_nm", "lat", "lon", "name_a", "name_b",
            "flag_a", "flag_b", "max_sog", "dist_port_nm")


def utc(ms: int | None) -> datetime | None:
    return None if ms is None else datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def load_positions() -> pd.DataFrame:
    df = pd.read_parquet(DATA / "positions.parquet")
    df = df[df.lat.between(ZONE.lat_min, ZONE.lat_max) & df.lon.between(ZONE.lon_min, ZONE.lon_max)]
    nearest = [min((gaps.haversine_nm(la, lo, pla, plo), name) for name, pla, plo in geo.PORTS)
               for la, lo in zip(df.lat, df.lon)]
    return df.assign(source="sim", flag=None, dist_port_nm=[n[0] for n in nearest],
                     nearest_port=[n[1] for n in nearest])


def gap_events(df: pd.DataFrame, end_ms: int) -> list[dict]:
    events = []
    for mmsi, group in df.groupby("mmsi"):
        result = gaps.step(int(mmsi), None, group.to_dict("records"), False, 0, ZONE)
        events += result.events
        if result.timeout_ms and result.timeout_ms < end_ms:
            events += gaps.step(int(mmsi), result.state, [], True, end_ms, ZONE).events
    return events


def copy_rows(conn, table: str, cols: tuple[str, ...], rows) -> None:
    with conn.cursor().copy(f"COPY {table} ({', '.join(cols)}) FROM STDIN") as copy:
        for row in rows:
            copy.write_row(row)


def fill_database(conn, df: pd.DataFrame, events: list[dict], category: dict[int, str]) -> None:
    conn.execute("TRUNCATE positions, vessels, gaps, gaps_staging, encounters, encounters_staging")
    copy_rows(conn, "positions", ("ts", "mmsi", "source", "lat", "lon", "sog", "ingest_ts", "processed_ts"),
              ((t := utc(int(r.ts_ms)), int(r.mmsi), "sim", r.lat, r.lon, r.sog, t, t) for r in df.itertuples()))
    first = utc(int(df.ts_ms.min()))
    copy_rows(conn, "vessels", ("mmsi", "source", "category", "mid", "mid_valid", "first_static_ts", "last_static_ts"),
              ((m, "sim", c, m // 1_000_000, True, first, first) for m, c in category.items()))
    rows = [{**e, "start_ts": utc(e["start_ts_ms"]), "end_ts": utc(e["end_ts_ms"])} for e in events]
    copy_rows(conn, "gaps_staging", (*GAP_COLS, "event_type", "batch_id"),
              ([r[c] for c in GAP_COLS] + [r["event_type"], 0] for r in rows))
    gap_sink.merge(conn, gaps.GAP_MINUTES)


def run_encounters(conn, spark: SparkSession, df: pd.DataFrame) -> None:
    slow = df[(df.sog <= encounters.MAX_SOG_KN) & (df.dist_port_nm >= encounters.MIN_PORT_NM)]
    slow = slow.assign(h3_r7=[h3.latlng_to_cell(a, b, 7) for a, b in zip(slow.lat, slow.lon)],
                       ts=pd.to_datetime(slow.ts_ms, unit="ms", utc=True), flag="?")
    columns = ["mmsi", "ts", "source", "lat", "lon", "sog", "h3_r7", "ship_name", "flag", "dist_port_nm", "nav_status"]
    pairs = encounters.proximity_pairs(encounters.slow_positions(spark.createDataFrame(slow[columns])))
    rows = encounters.summarize(pairs).withColumns(
        {"first_ts": encounters.F.unix_millis("first_ts"), "last_ts": encounters.F.unix_millis("last_ts")}).collect()
    copy_rows(conn, "encounters_staging", (*OBS_COLS, "batch_id"),
              ([utc(r[c]) if c in ("first_ts", "last_ts") else r[c] for c in OBS_COLS] + [0] for r in rows))
    encounter_sink.merge(conn, encounters.ENCOUNTER_MIN_MINUTES)


def report(conn, truth: dict) -> None:
    limit = truth["end_ms"] - EDGE_MS
    found = conn.execute("""SELECT mmsi_a, mmsi_b, extract(epoch FROM start_ts) * 1000, extract(epoch FROM end_ts) * 1000,
                                   verdict, category_a, category_b FROM encounters""").fetchall()
    meetings = [m for m in truth["meetings"] if m["start_ms"] < limit]

    def match(m: dict):
        end = m["start_ms"] + m["minutes"] * 60_000
        return [f for f in found if (f[0], f[1]) == (m["a"], m["b"])
                and float(f[2]) <= end + 600_000 and float(f[3]) >= m["start_ms"] - 600_000]

    for dark, label in ((False, "balises allumées"), (True, "B coupe sa balise")):
        group = [m for m in meetings if m["dark"] is dark]
        verdicts = pd.Series([(match(m) or [[None] * 4 + ["non détectée"]])[0][4] for m in group]).value_counts()
        print(f"RENCONTRES, {label} : {len(group)} simulées -> {verdicts.to_dict()}")
    errors = [abs((float(f[3]) - float(f[2])) / 60_000 - m["minutes"])
              for m in meetings if not m["dark"] for f in match(m)[:1]]
    if errors:
        print(f"Écart de durée (balises allumées) : médiane {pd.Series(errors).median():.1f} min, max {max(errors):.1f} min")
    known = {(m["a"], m["b"]) for m in truth["meetings"]}
    false = [f for f in found if f[4] in SUSPECT and (f[0], f[1]) not in known]
    print(f"Faux positifs (verdict suspect sans rencontre simulée) : {len(false)} {[f[4:] for f in false[:5]]}")
    print("Épisodes par verdict :", pd.Series([f[4] for f in found]).value_counts().to_dict())

    rows = conn.execute("SELECT mmsi, extract(epoch FROM start_ts) * 1000, verdict FROM gaps").fetchall()
    dark = [(d["mmsi"], d["start_ms"], "transit") for d in truth["dark"] if d["start_ms"] < limit]
    dark_b = [m for m in meetings if m["dark"]]
    hits = [next((g[2] for g in rows if g[0] == mmsi and abs(float(g[1]) - start) < 300_000), "non détectée")
            for mmsi, start, _ in dark]
    print(f"COUPURES en transit : {len(dark)} simulées -> {pd.Series(hits).value_counts().to_dict()}")
    starts = [(d["mmsi"], d["start_ms"]) for d in truth["dark"]] + [
        (x, m["start_ms"] + 360_000) for m in truth["meetings"] if m["dark"] for x in (m["a"], m["b"])]
    extra = [g for g in rows if g[2] == "suspecte"
             and not any(g[0] == x and abs(float(g[1]) - s) < 300_000 for x, s in starts)]
    print(f"Coupures suspectes sans cause simulée : {len(extra)} ({len(dark_b)} coupures pendant un transfert à part)")


def main() -> None:
    db = DbConfig.from_env()
    if not db.name.endswith("_eval"):
        raise SystemExit("Refus : DB_NAME doit finir par _eval (la base est vidée)")
    truth = json.loads((DATA / "truth.json").read_text())
    df = load_positions()
    category = {int(m): registry_category(int(t)) for m, t in df.groupby("mmsi").ship_type.first().items()}
    spark = (SparkSession.builder.master("local[2]").appName("eval").config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    with db.connect() as conn:
        fill_database(conn, df, gap_events(df, truth["end_ms"]), category)
        run_encounters(conn, spark, df)
        report(conn, truth)


def registry_category(ship_type: int) -> str:
    return next(name for name, codes in registry.CATEGORIES if ship_type in codes)


if __name__ == "__main__":
    main()