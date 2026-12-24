"""Test de fumée : envoie des messages au format Digitraffic dans Kafka via le même
code que le producer live (handle_message). Usage, sur une pile vide :

    docker compose run --rm --no-deps -v ./tests:/tests archiver python /tests/smoke_kafka.py

Attention : les messages synthétiques restent dans Kafka. Repartir ensuite d'une pile propre
avec `docker compose down -v` et supprimer data/raw.
"""

import json
import logging
import sys
import time

from darkfleet import config
from darkfleet.kafka_io import make_producer
from darkfleet.live_producer import Stats, handle_message

N_SHIPS = 20
N_POSITIONS = 5


def position(step: int, now: int) -> str:
    return json.dumps({"time": now - 60 * (N_POSITIONS - step), "lat": 59.9 + step * 0.01, "lon": 25.6, "sog": 10.0,
                       "cog": 0.0, "heading": 0, "navStat": 0, "posAcc": True})


def static(mmsi: int, now: int) -> str:
    return json.dumps({"timestamp": now * 1000, "name": f"SMOKE {mmsi}", "type": 70,
                       "refA": 100, "refB": 20, "refC": 10, "refD": 10})


def main() -> int:
    logging.basicConfig(level=logging.INFO)
    producer = make_producer(config.kafka_bootstrap())
    stats, now = Stats(), int(time.time())
    for i in range(N_SHIPS):
        mmsi = 990_000_000 + i
        handle_message(f"vessels-v2/{mmsi}/metadata", static(mmsi, now), producer, stats, source="sim")
        for step in range(N_POSITIONS):
            handle_message(f"vessels-v2/{mmsi}/location", position(step, now), producer, stats, source="sim")
    handle_message("vessels-v2/990000000/location", "pas du json", producer, stats)
    handle_message("vessels-v2/990000000/inconnu", "{}", producer, stats)
    left = producer.flush(15)
    print(dict(stats.counts), "non livrés:", left)
    expected = {
        "produced_ais.raw": N_SHIPS * N_POSITIONS,
        "produced_ais.static": N_SHIPS,
        "rejected_bad_json": 1,
        "rejected_unsupported_type": 1,
    }
    ok = left == 0 and all(stats.counts[k] == v for k, v in expected.items())
    print("SMOKE OK" if ok else "SMOKE FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
