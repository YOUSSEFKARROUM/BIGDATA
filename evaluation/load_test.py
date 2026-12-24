"""Test de charge : rejoue le trafic réel par paliers de vitesse et mesure la chaîne complète.

À lancer depuis la machine hôte, à la racine du projet :
    python evaluation/load_test.py --label apres --plan 1x75,10x75,25x75,50x75

Pendant la mesure, spark-clean et spark-detect travaillent sur le replay (topics, base et
checkpoints séparés) ; le direct continue de s'accumuler dans Kafka. À la fin, les jobs sont
rendus au direct. Résultats bruts dans data/load/<label>/ (tracés par plot_load.py).
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "data" / "load"
REPLAY = ["docker", "compose", "-f", "docker-compose.yml", "-f", "docker-compose.replay.yml"]
LIVE = ["docker", "compose"]
JOBS = ["spark-clean", "spark-detect"]
DB = "darkfleet_replay"
SCHEMAS = ["01-schema", "03-vessels", "04-gaps", "05-encounters", "06-anomalies"]
TOPICS = {"replay.raw": 6, "replay.static": 3, "replay.clean": 6}
READY = {"spark-clean": "Requêtes démarrées", "spark-detect": "Requêtes démarrées"}
START_TIMEOUT_S, DRAIN_TIMEOUT_S = 240, 240


def run(*command: str, check: bool = True, env: dict[str, str] | None = None) -> str:
    result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, encoding="utf-8", errors="replace",
                            env={**os.environ, **(env or {})})
    if check and result.returncode:
        raise SystemExit(f"Échec : {' '.join(command)}\n{result.stderr[-2000:]}")
    return result.stdout + result.stderr


def psql(database: str, *args: str) -> str:
    return run("docker", "exec", "timescaledb", "psql", "-q", "-v", "ON_ERROR_STOP=1", "-U", "darkfleet", "-d", database, *args)


def reset() -> None:
    """Repart de zéro : base, topics et checkpoints du replay uniquement."""
    psql("postgres", "-c", f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
    psql("postgres", "-c", f"CREATE DATABASE {DB}")
    for name in SCHEMAS:
        psql(DB, "-f", f"/docker-entrypoint-initdb.d/{name}.sql")
    kafka = ["docker", "exec", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9092"]
    for topic, partitions in TOPICS.items():
        run(*kafka, "--delete", "--if-exists", "--topic", topic)
    time.sleep(3)
    for topic, partitions in TOPICS.items():
        run(*kafka, "--create", "--topic", topic, "--partitions", str(partitions), "--replication-factor", "1")
    run(*LIVE, "--profile", "tools", "run", "--rm", "-T", "--no-deps", "-v", "darkfleet_spark-checkpoints:/opt/checkpoints",
        "--entrypoint", "rm", "spark-tools", "-rf", "/opt/checkpoints/replay")


def wait_ready() -> None:
    deadline = time.time() + START_TIMEOUT_S
    while time.time() < deadline:
        if all(text in run("docker", "logs", job) for job, text in READY.items()):
            return
        time.sleep(3)
    raise SystemExit("Les jobs Spark n'ont pas démarré à temps")


def progress(job: str) -> list[dict]:
    lines = run("docker", "logs", job).replace("\r", "\n").splitlines()
    return [json.loads(line.split("PROGRESS ", 1)[1]) for line in lines if "PROGRESS " in line]


def wait_drained(sent: int) -> bool:
    """Attend que toute la chaîne ait lu les positions rejouées."""
    deadline = time.time() + DRAIN_TIMEOUT_S
    while time.time() < deadline:
        clean = max((p["read"] for p in progress("spark-clean") if p["query"] == "clean_enrich"), default=0)
        lasts = {p["query"]: p["read"] for p in progress("spark-detect")}
        kept = int(psql(DB, "-tAc", "SELECT coalesce(sum(received - bad_mmsi - bad_position - out_of_zone - bad_time), 0) "
                                    "FROM etl_quality"))
        if clean >= sent and len(lasts) == 3 and all(read >= kept for read in lasts.values()):
            return True
        time.sleep(5)
    return False


def measure(label: str, plan: str) -> None:
    folder = OUT / label
    folder.mkdir(parents=True, exist_ok=True)
    print("Remise à zéro du replay")
    run(*LIVE, "stop", *JOBS)
    reset()
    run(*REPLAY, "up", "-d", "--no-deps", "--force-recreate", *JOBS)
    wait_ready()
    print(f"Replay {plan}")
    output = run(*LIVE, "--profile", "replay", "run", "--rm", "-T", "--no-deps", "replay",
                 env={"REPLAY_PLAN": plan, "REPLAY_COUNTS": f"/data/load/{label}/sent.csv"})
    print(output.strip().splitlines()[-1])
    rows = [line.split(",") for line in (folder / "sent.csv").read_text().splitlines()[1:]]
    drained = wait_drained(sum(int(n) for _, topic, n in rows if topic == "ais.raw"))
    print("Chaîne vidée" if drained else "ATTENTION : la chaîne n'a pas tout traité dans le délai")
    batches = [p for job in JOBS for p in progress(job)]
    stats = run("docker", "stats", "--no-stream", "--format", "{{.Name}},{{.MemUsage}},{{.CPUPerc}}")
    (folder / "run.json").write_text(json.dumps({"plan": plan, "drained": drained, "batches": batches,
                                                 "stats": stats.splitlines()}, indent=1), encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--label", required=True)
    parser.add_argument("--plan", default="1x75,10x75,25x75,50x75")
    args = parser.parse_args()
    try:
        measure(args.label, args.plan)
    finally:
        print("Retour des jobs sur le direct")
        run(*LIVE, "up", "-d", "--no-deps", "--force-recreate", *JOBS)


if __name__ == "__main__":
    main()
