"""Simulateur de trafic maritime dans le golfe de Finlande.

Sert à tester le pipeline sans réseau et à injecter des scénarios connus (coupure de balise,
rencontre en mer) pour mesurer la détection : le trafic réel n'a pas de vérité terrain.

Les messages produits ont exactement le format de Digitraffic et passent par le même code que le
flux live (handle_message), avec source="sim". Les noms commencent par "SIM " : aucune confusion
possible avec un vrai navire.

Défauts injectés volontairement (pour tester le nettoyage Spark) : cap 511, vitesse 102.3,
position (0,0) ou lat 91, hors zone, MMSI invalide, doublons.

Scénarios injectés (vérité terrain pour mesurer les détecteurs) :
- navires « fantômes » qui changent d'identité (jour 3) ;
- coupures de balise : un cargo en route coupe son AIS 20 à 45 min (jour 4). Chaque coupure
  est journalisée (« Coupure simulée : … ») pour calculer précision et rappel ;
- rendez-vous en mer : des paires de pétroliers se retrouvent en mer et dérivent côte
  à côte 35 à 60 min (jours 6-7). Dans une partie des cas, l'un des deux coupe sa balise pendant
  le transfert. Chaque rendez-vous est journalisé (« Rencontre simulée : … ») ;
- trajectoires anormales et positions falsifiées (jours 8-9) : voir odd_behaviour.py.
"""

from __future__ import annotations

import json
import logging
import math
import os
import random
import signal
import time
from dataclasses import dataclass, field

from . import config, odd_behaviour
from .ais_parser import TOPIC_ROOT
from .kafka_io import make_producer
from .live_producer import Stats, handle_message

log = logging.getLogger("simulator")

KNOT_M_PER_S = 1852 / 3600
M_PER_DEG_LAT = 111_320
STATIC_EVERY_S = 360
DARK_MIN_S, DARK_MAX_S = 20 * 60, 45 * 60
MEET_MIN_S, MEET_MAX_S = 35 * 60, 60 * 60
RENDEZVOUS_SPEED_KN = 14.0
# Points de rendez-vous : à plus de 10 NM de tout port, au sud de la voie de transit.
MEETING_POINTS = [(59.80, 26.15), (59.76, 25.55), (59.42, 23.10)]
ARRIVAL_M = 10
PAIR_SPACING_DEG = 0.08           # 2,4 NM à cette latitude
FIRST_APPROACH_NM = 3.0           # premier rendez-vous rapide (démonstration)

# Itinéraires (lat, lon) relevés sur le trafic réel du 2026-12-22 : circulation à droite, donc voie
# vers l'est au sud, voie vers l'ouest au nord. Côté mer, les voies commencent et finissent HORS de la
# zone suivie (59.0,22.5 → 60.8,30.3) ; à l'est, elles finissent dans un port (Primorsk), comme en
# réalité : un cargo n'apparaît et ne disparaît jamais en pleine mer.
PRIMORSK = (60.34, 28.71)
EASTBOUND = [(59.24, 22.14), (59.42, 22.70), (59.60, 23.40), (59.70, 24.20), (59.79, 25.05), (59.90, 26.00),
             (59.94, 26.95), (60.03, 27.40), (60.08, 27.90), (60.11, 28.35), (60.27, 28.60), PRIMORSK]
WESTBOUND = [PRIMORSK, (60.27, 28.55), (60.15, 28.20), (60.13, 27.60), (60.14, 27.00), (59.99, 26.40),
             (59.92, 25.74), (59.83, 24.80), (59.70, 23.80), (59.58, 23.05), (59.50, 22.60), (59.35, 22.10)]
HELSINKI_TALLINN = [(60.14, 24.92), (59.80, 24.85), (59.47, 24.77)]
HELSINKI_MUUGA = [(60.20, 25.20), (60.05, 25.18), (59.80, 25.00), (59.51, 24.96)]
UST_LUGA_ANCHORAGE = (59.78, 28.42)
FISHING_GROUND = (59.72, 27.50)

FLAG_MIDS = [230, 276, 273, 351, 636, 248, 538, 256, 229, 255, 626, 477, 219]


@dataclass
class Ship:
    mmsi: int
    name: str
    ship_type: int
    behaviour: str               # "transit", "ferry", "anchored", "fishing"
    lat: float
    lon: float
    sog: float
    cog: float = 0.0
    route: list[tuple[float, float]] = field(default_factory=list)
    target: int = 1
    next_report: float = 0.0
    next_static: float = 0.0
    shadow: bool = False         # navire « fantôme » : change d'identité à chaque fiche
    identity: int = 0            # nombre d'identités déjà utilisées
    static_sent: bool = False
    dark_from: float = 0.0       # balise coupée de dark_from à dark_until (scénarios de coupure)
    dark_until: float = 0.0
    odd: odd_behaviour.Odd | None = None   # trajectoire anormale en cours (jours 8-9)

    def report_interval(self) -> float:
        """Intervalles AIS de classe A (simplifiés) : 10 s en route, 3 min au mouillage."""
        return 180.0 if self.sog < 1 else 10.0


def _bearing_and_distance(lat1: float, lon1: float, lat2: float, lon2: float) -> tuple[float, float]:
    dy = (lat2 - lat1) * M_PER_DEG_LAT
    dx = (lon2 - lon1) * M_PER_DEG_LAT * math.cos(math.radians(lat1))
    return (math.degrees(math.atan2(dx, dy)) + 360) % 360, math.hypot(dx, dy)


def _advance(ship: Ship, dt: float, rng: random.Random) -> None:
    if ship.behaviour == "anchored":
        ship.lat += rng.gauss(0, 0.00002)
        ship.lon += rng.gauss(0, 0.00002)
        ship.sog = abs(rng.gauss(0.1, 0.05))
        return
    if ship.behaviour == "fishing":
        ship.cog = (ship.cog + rng.gauss(0, 15)) % 360
        ship.sog = max(0.5, min(6.0, ship.sog + rng.gauss(0, 0.3)))
        # rappel vers la zone de pêche
        bearing, dist = _bearing_and_distance(ship.lat, ship.lon, *FISHING_GROUND)
        if dist > 15_000:
            ship.cog = bearing
    else:
        dest = ship.route[ship.target]
        bearing, dist = _bearing_and_distance(ship.lat, ship.lon, *dest)
        ship.cog = odd_behaviour.course(ship, bearing, dt)
        if dist < 300:
            if ship.target + 1 < len(ship.route):
                ship.target += 1
            else:
                if ship.behaviour == "ferry":  # le ferry repart en sens inverse
                    ship.route.reverse()
                else:
                    # Le cargo sort de la zone ; un AUTRE navire (nouveau MMSI) entre au départ.
                    # Garder le même MMSI créerait un saut de position impossible, que les
                    # détecteurs (coupures, spoofing) prendraient à tort pour une anomalie.
                    ship.mmsi = new_mmsi(rng)
                    ship.lat, ship.lon = ship.route[0]
                    ship.next_static = 0.0  # le nouveau navire diffuse sa fiche tout de suite
                    ship.static_sent = False
                    ship.odd = None
                ship.target = 1
            return
    step = ship.sog * KNOT_M_PER_S * dt
    ship.lat += step * math.cos(math.radians(ship.cog)) / M_PER_DEG_LAT
    ship.lon += step * math.sin(math.radians(ship.cog)) / (M_PER_DEG_LAT * math.cos(math.radians(ship.lat)))


def new_mmsi(rng: random.Random) -> int:
    return rng.choice(FLAG_MIDS) * 1_000_000 + rng.randint(0, 999_999)


def make_fleet(n_ships: int, rng: random.Random, shadow_share: float = 0.0) -> list[Ship]:
    kinds = [
        ("transit", 0.55, 70), ("ferry", 0.15, 60), ("anchored", 0.15, 80), ("fishing", 0.15, 30),
    ]
    fleet = []
    for i in range(n_ships):
        roll, acc = rng.random(), 0.0
        for behaviour, share, ship_type in kinds:
            acc += share
            if roll <= acc:
                break
        ship = Ship(mmsi=new_mmsi(rng), name=f"SIM {behaviour.upper()} {i:03d}", ship_type=ship_type,
                    behaviour=behaviour, lat=0, lon=0, sog=0)
        if behaviour == "transit":
            ship.route = list(rng.choice([WESTBOUND, EASTBOUND]))
            start = rng.randrange(1, len(ship.route) - 1)  # dans la zone
            ship.lat, ship.lon = ship.route[start]
            ship.target, ship.sog = start + 1, rng.uniform(10, 18)
            if rng.random() < shadow_share:
                ship.shadow, ship.ship_type, ship.name = True, 80, f"SIM SHADOW {i:03d}"
        elif behaviour == "ferry":
            ship.route = list(rng.choice([HELSINKI_TALLINN, HELSINKI_MUUGA]))
            ship.lat, ship.lon = ship.route[0]
            ship.sog = rng.uniform(18, 26)
        elif behaviour == "anchored":
            ship.lat = UST_LUGA_ANCHORAGE[0] + rng.uniform(-0.03, 0.03)
            ship.lon = UST_LUGA_ANCHORAGE[1] + rng.uniform(-0.03, 0.03)
        else:
            ship.lat = FISHING_GROUND[0] + rng.uniform(-0.1, 0.1)
            ship.lon = FISHING_GROUND[1] + rng.uniform(-0.1, 0.1)
            ship.sog, ship.cog = rng.uniform(2, 5), rng.uniform(0, 360)
        ship.next_report = rng.uniform(0, 10)
        fleet.append(ship)
    return fleet


@dataclass
class RendezvousPair:
    """Deux pétroliers qui se retrouvent en mer, dérivent côte à côte, puis repartent vers le
    rendez-vous suivant (avec les mêmes MMSI : une navette de transbordement)."""
    a: Ship
    b: Ship
    meet: tuple[float, float]
    index: int = 0
    phase: str = "approach"       # approach | transfer
    transfer_left: float = 0.0
    dark_b: bool = False          # B coupe sa balise pendant ce transfert
    meetings: int = 0


def meeting_place(index: int, point: tuple[float, float]) -> tuple[float, float]:
    """Chaque paire a son propre lieu (décalé de 2,4 NM) : deux paires ne se mélangent jamais."""
    return point[0], point[1] + PAIR_SPACING_DEG * index


def _slot(pair: RendezvousPair, ship: Ship) -> tuple[float, float]:
    """Les deux navires s'amarrent bord à bord, à ~35 m (écart observé sur le trafic réel)."""
    offset = 0.00016 if ship is pair.a else -0.00016
    return pair.meet[0] + offset, pair.meet[1]


def _sail_towards(ship: Ship, target: tuple[float, float], dt: float) -> bool:
    """Avance vers target ; True une fois arrivé (à moins de ARRIVAL_M mètres)."""
    ship.cog, dist = _bearing_and_distance(ship.lat, ship.lon, *target)
    if dist < ARRIVAL_M:
        return True
    step = min(ship.sog * KNOT_M_PER_S * dt, dist)
    ship.lat += step * math.cos(math.radians(ship.cog)) / M_PER_DEG_LAT
    ship.lon += step * math.sin(math.radians(ship.cog)) / (M_PER_DEG_LAT * math.cos(math.radians(ship.lat)))
    return False


def _drift(ship: Ship, rng: random.Random) -> None:
    ship.sog = abs(rng.gauss(0.3, 0.1))
    ship.lat += rng.gauss(0, 0.00001)
    ship.lon += rng.gauss(0, 0.00001)


def make_rendezvous_pairs(n_pairs: int, rng: random.Random, first_index: int) -> list[RendezvousPair]:
    pairs = []
    for k in range(n_pairs):
        meet = meeting_place(k, MEETING_POINTS[k % len(MEETING_POINTS)])
        ships = []
        for role, bearing in (("A", rng.uniform(0, 180)), ("B", rng.uniform(180, 360))):
            d_deg = FIRST_APPROACH_NM / 60
            lat = meet[0] + d_deg * math.cos(math.radians(bearing))
            lon = meet[1] + d_deg * math.sin(math.radians(bearing)) / math.cos(math.radians(meet[0]))
            ships.append(Ship(mmsi=new_mmsi(rng), name=f"SIM TANKER {first_index + k:03d}{role}", ship_type=80,
                              behaviour="rendezvous", lat=lat, lon=lon, sog=RENDEZVOUS_SPEED_KN,
                              next_report=rng.uniform(0, 10)))
        pairs.append(RendezvousPair(a=ships[0], b=ships[1], meet=meet, index=k))
    return pairs


def advance_pair(pair: RendezvousPair, dt: float, rng: random.Random, dark_share: float) -> str | None:
    """Fait avancer une paire. Renvoie "start" au début d'un transfert, "end" à la fin."""
    if pair.phase == "approach":
        arrived = []
        for ship in (pair.a, pair.b):
            done = _sail_towards(ship, _slot(pair, ship), dt)
            if done:
                _drift(ship, rng)      # le premier arrivé attend l'autre
            arrived.append(done)
        if all(arrived):
            pair.phase, pair.meetings = "transfer", pair.meetings + 1
            pair.transfer_left = rng.uniform(MEET_MIN_S, MEET_MAX_S)
            pair.dark_b = rng.random() < dark_share
            return "start"
        return None
    for ship in (pair.a, pair.b):
        _drift(ship, rng)
    pair.transfer_left -= dt
    if pair.transfer_left > 0:
        return None
    places = [meeting_place(pair.index, p) for p in MEETING_POINTS]
    pair.meet = rng.choice([p for p in places if p != pair.meet])
    pair.phase = "approach"
    for ship in (pair.a, pair.b):
        ship.sog = RENDEZVOUS_SPEED_KN
    return "end"


def position_message(ship: Ship, now: float, rng: random.Random, fault_rate: float) -> tuple[str, dict]:
    lat, lon = odd_behaviour.reported_position(ship)
    sog, heading, mmsi = round(ship.sog, 1), round(ship.cog), ship.mmsi
    if rng.random() < fault_rate:
        fault = rng.choice(["heading", "sog", "zero", "lat91", "out_of_zone", "bad_mmsi"])
        if fault == "heading":
            heading = 511
        elif fault == "sog":
            sog = 102.3
        elif fault == "zero":
            lat, lon = 0.0, 0.0
        elif fault == "lat91":
            lat = 91.0
        elif fault == "out_of_zone":
            lat, lon = lat + 3.0, lon
        else:
            mmsi = rng.randint(1, 99_999)
    return f"{TOPIC_ROOT}/{mmsi}/location", {
        "time": int(now), "lat": lat, "lon": lon, "sog": sog, "cog": round(ship.cog, 1), "heading": heading,
        "navStat": 1 if ship.behaviour == "anchored" else 0, "rot": 0, "posAcc": True, "raim": False,
    }


def rotate_identity(ship: Ship) -> None:
    """Navire fantôme : nouveau nom et nouvel indicatif, même MMSI (même transpondeur)."""
    ship.identity += 1
    base = ship.name.split(" /")[0]
    ship.name = f"{base} /{ship.identity}"


def callsign(ship: Ship) -> str:
    return f"SIM{ship.mmsi % 1000:03d}{ship.identity}"


def static_message(ship: Ship, now: float) -> tuple[str, dict]:
    return f"{TOPIC_ROOT}/{ship.mmsi}/metadata", {
        "timestamp": int(now * 1000), "name": ship.name, "type": ship.ship_type, "callSign": callsign(ship),
        "destination": "SIMULATION", "refA": 120, "refB": 30, "refC": 12, "refD": 12,
    }


def maybe_go_dark(ship: Ship, now: float, dt: float, rng: random.Random, dark_rate_per_hour: float) -> bool:
    """Scénario de coupure : un cargo en route, pas sur sa dernière étape (il resterait dans la
    zone pendant le silence), coupe sa balise avec une probabilité dark_rate_per_hour par heure."""
    eligible = (ship.behaviour == "transit" and ship.dark_until <= now and ship.odd is None
                and ship.target < len(ship.route) - 1)
    if not eligible or rng.random() >= dark_rate_per_hour * dt / 3600:
        return False
    ship.dark_from, ship.dark_until = now, now + rng.uniform(DARK_MIN_S, DARK_MAX_S)
    return True


def run(n_ships: int, fault_rate: float, duplicate_rate: float, shadow_share: float,
        dark_rate_per_hour: float, sts_pairs: int, sts_dark_share: float, odd_rate_per_hour: float,
        seed: int | None) -> None:
    rng = random.Random(seed)
    fleet = make_fleet(n_ships, rng, shadow_share)
    pairs = make_rendezvous_pairs(sts_pairs, rng, first_index=n_ships)
    fleet += [ship for pair in pairs for ship in (pair.a, pair.b)]
    producer = make_producer(config.kafka_bootstrap())
    stats = Stats()
    running = True

    def stop(*_) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    log.info("Simulation de %d navires dont %d fantômes (défauts %.1f %%, doublons %.1f %%, "
             "coupures %.2f par navire et par heure)", n_ships, sum(s.shadow for s in fleet),
             fault_rate * 100, duplicate_rate * 100, dark_rate_per_hour)
    log.info("%d paire(s) de pétroliers en rendez-vous (balise coupée pendant %.0f %% des transferts)",
             sts_pairs, sts_dark_share * 100)
    last = time.time()
    try:
        while running:
            now = time.time()
            dt, last = now - last, now
            for pair in pairs:
                event = advance_pair(pair, dt, rng, sts_dark_share)
                if event == "start":
                    log.info("Rencontre simulée : MMSI %d et %d, %s et %s, à (%.4f, %.4f), pendant %.0f min%s",
                             pair.a.mmsi, pair.b.mmsi, pair.a.name, pair.b.name, *pair.meet,
                             pair.transfer_left / 60, ", B balise coupée" if pair.dark_b else "")
                    if pair.dark_b:  # B se tait 6 min après le début, jusqu'à 10 min après le départ
                        pair.b.dark_from = now + 360
                        pair.b.dark_until = now + pair.transfer_left + 600
            for ship in fleet:
                if ship.behaviour != "rendezvous":
                    _advance(ship, dt, rng)
                if maybe_go_dark(ship, now, dt, rng, dark_rate_per_hour):
                    log.info("Coupure simulée : MMSI %d, %s, pendant %.0f min depuis (%.4f, %.4f)",
                             ship.mmsi, ship.name, (ship.dark_until - now) / 60, ship.lat, ship.lon)
                odd_behaviour.stop_if_over(ship, now)
                odd = odd_behaviour.maybe_start(ship, now, dt, rng, odd_rate_per_hour)
                if odd:
                    log.info("Anomalie simulée : MMSI %d, %s, %s pendant %.0f min depuis (%.4f, %.4f)",
                             ship.mmsi, ship.name, odd.kind, (odd.until - now) / 60, ship.lat, ship.lon)
                if ship.dark_from <= now < ship.dark_until:
                    continue  # balise coupée : ni position ni fiche statique
                if now >= ship.next_static:
                    if ship.shadow and ship.static_sent:
                        rotate_identity(ship)
                    topic, body = static_message(ship, now)
                    handle_message(topic, json.dumps(body), producer, stats, source="sim")
                    ship.static_sent = True
                    ship.next_static = now + STATIC_EVERY_S
                if now >= ship.next_report:
                    topic, body = position_message(ship, now, rng, fault_rate)
                    raw = json.dumps(body)
                    handle_message(topic, raw, producer, stats, source="sim", ship_name=ship.name)
                    if rng.random() < duplicate_rate:  # même message reçu par deux stations
                        handle_message(topic, raw, producer, stats, source="sim", ship_name=ship.name)
                    ship.next_report = now + ship.report_interval()
            stats.report_if_due()
            time.sleep(1.0)
    finally:
        producer.flush(10)
        log.info("Simulateur arrêté")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s : %(message)s")
    run(
        n_ships=int(os.environ.get("SIM_SHIPS", "60")),
        fault_rate=float(os.environ.get("SIM_FAULT_RATE", "0.02")),
        duplicate_rate=float(os.environ.get("SIM_DUPLICATE_RATE", "0.01")),
        shadow_share=float(os.environ.get("SIM_SHADOW_SHARE", "0.05")),
        dark_rate_per_hour=float(os.environ.get("SIM_DARK_RATE", "0.1")),
        sts_pairs=int(os.environ.get("SIM_STS_PAIRS", "2")),
        sts_dark_share=float(os.environ.get("SIM_STS_DARK_SHARE", "0.5")),
        odd_rate_per_hour=float(os.environ.get("SIM_ODD_RATE", "0.1")),
        seed=int(os.environ["SIM_SEED"]) if os.environ.get("SIM_SEED") else None,
    )


if __name__ == "__main__":
    main()
