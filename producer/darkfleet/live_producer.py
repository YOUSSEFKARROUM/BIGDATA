"""Lit le flux AIS temps réel de Digitraffic (Fintraffic) et le publie dans Kafka.

- source : MQTT sur WebSocket, sans clé ; données sous licence CC BY 4.0,
  « Source: Fintraffic / digitraffic.fi, license CC 4.0 BY » ;
- clé Kafka = MMSI : tous les messages d'un navire vont dans la même partition, dans l'ordre ;
- le flux couvre toute la Finlande : seuls les navires vus dans la zone suivie sont publiés ;
- les positions ne contiennent pas le nom du navire : il est repris de sa dernière fiche ;
- reconnexion automatique (paho) avec attente exponentielle, et redémarrage si le flux se tait.
"""

from __future__ import annotations

import gzip
import json
import logging
import signal
import threading
import time
import urllib.request
from collections import Counter

import paho.mqtt.client as mqtt

from . import config
from .ais_parser import TOPIC_ROOT, AisParseError, ParsedMessage, normalize_rest_vessel, parse_message, split_topic
from .kafka_io import encode, make_producer

MQTT_HOST, MQTT_PORT, MQTT_PATH = "meri.digitraffic.fi", 443, "/mqtt"
VESSELS_URL = "https://meri.digitraffic.fi/api/ais/v1/vessels"
CLIENT_NAME = "darkfleet/1.0"        # en-tête demandé par Digitraffic ; aucune donnée personnelle
STATS_EVERY_S = 60
BACKOFF_START_S, BACKOFF_MAX_S = 1, 60
SILENCE_TIMEOUT_S = 120              # pas un seul message pendant 2 min : connexion considérée morte
ZONE_MARGIN_DEG = 0.1                # même marge que le contrôle de zone de Spark
SNAPSHOT_MAX_AGE_MS = 24 * 3600 * 1000
SNAPSHOT_ATTEMPTS, SNAPSHOT_RETRY_S = 4, 5.0

log = logging.getLogger("live_producer")


class Stats:
    def __init__(self) -> None:
        self.counts: Counter[str] = Counter()
        self.last_report = time.monotonic()

    def report_if_due(self) -> None:
        now = time.monotonic()
        if now - self.last_report >= STATS_EVERY_S:
            log.info("Stats %ds : %s", STATS_EVERY_S, dict(self.counts) or "aucun message")
            self.counts = Counter()
            self.last_report = now


def publish(producer, parsed: ParsedMessage, stats: Stats) -> None:
    def on_delivery(err, msg) -> None:
        if err is not None:
            stats.counts["delivery_failed"] += 1
            log.error("Échec de livraison Kafka (topic=%s) : %s", msg.topic(), err)

    payload = encode(parsed.value)
    for attempt in range(2):
        try:
            producer.produce(parsed.topic, key=parsed.key, value=payload, on_delivery=on_delivery)
            stats.counts[f"produced_{parsed.topic}"] += 1
            break
        except BufferError:
            if attempt == 0:
                producer.poll(1)  # file d'envoi pleine : on laisse Kafka se vider puis on réessaie
    else:
        stats.counts["dropped_buffer_full"] += 1
    producer.poll(0)


def decode(topic: str, raw: str | bytes, stats: Stats, source: str = "live",
           ship_name: str | None = None) -> ParsedMessage | None:
    """Message brut → ParsedMessage, ou None (illisible : compté par motif, jamais bloquant)."""
    stats.counts["received"] += 1
    try:
        return parse_message(topic, json.loads(raw), int(time.time() * 1000), source, ship_name)
    except (ValueError, AisParseError) as exc:
        stats.counts[f"rejected_{getattr(exc, 'reason', 'bad_json')}"] += 1
        return None


def handle_message(topic: str, raw: str | bytes, producer, stats: Stats, source: str = "live",
                   ship_name: str | None = None) -> None:
    parsed = decode(topic, raw, stats, source, ship_name)
    if parsed is not None:
        publish(producer, parsed, stats)


class LiveFeed:
    """Filtre géographique et mémoire des fiches : quelques centaines de navires, en mémoire."""

    def __init__(self, box: config.BoundingBox, producer) -> None:
        self.box = box
        self.producer = producer
        self.stats = Stats()
        self.last_message = time.monotonic()
        self._cards: dict[str, ParsedMessage] = {}   # dernière fiche de chaque navire
        self._in_zone: set[str] = set()

    def on_payload(self, topic: str, raw: str | bytes) -> None:
        self.last_message = time.monotonic()
        if topic == f"{TOPIC_ROOT}/status":          # battement de cœur du service
            self.stats.counts["heartbeat"] += 1
            return
        parsed = decode(topic, raw, self.stats, ship_name=self._name(topic))
        if parsed is None:
            return
        if parsed.topic == config.TOPIC_STATIC:
            self._on_card(parsed)
        else:
            self._on_position(parsed)

    def _name(self, topic: str) -> str | None:
        try:
            card = self._cards.get(str(split_topic(topic)[0]))
        except AisParseError:
            return None
        return card.value["name"] if card else None

    def _on_card(self, parsed: ParsedMessage) -> None:
        known = self._cards.get(parsed.key)
        if known and known.value["ts_ms"] > parsed.value["ts_ms"]:
            return
        self._cards[parsed.key] = parsed
        if parsed.key in self._in_zone:
            publish(self.producer, parsed, self.stats)

    def _on_position(self, parsed: ParsedMessage) -> None:
        lat, lon = parsed.value["lat"], parsed.value["lon"]
        impossible = abs(lat) > 90 or abs(lon) > 180 or (lat, lon) == (0.0, 0.0)
        if impossible:
            publish(self.producer, parsed, self.stats)   # Spark la rejette et la compte
            return
        if not self.box.contains(lat, lon, ZONE_MARGIN_DEG):
            self.stats.counts["filtered_out_of_zone"] += 1
            return
        if parsed.key not in self._in_zone:
            self._in_zone.add(parsed.key)
            if parsed.key in self._cards:
                publish(self.producer, self._cards[parsed.key], self.stats)
        publish(self.producer, parsed, self.stats)


def fetch_cards(now_ms: int) -> list[tuple[str, str]]:
    """Fiches connues au démarrage (un seul appel REST) : sinon, jusqu'à 6 min sans nom ni type."""
    request = urllib.request.Request(
        f"{VESSELS_URL}?from={now_ms - SNAPSHOT_MAX_AGE_MS}",
        headers={"Accept-Encoding": "gzip", "Digitraffic-User": CLIENT_NAME, "User-Agent": CLIENT_NAME})
    with urllib.request.urlopen(request, timeout=30) as response:
        body = response.read()
        if response.headers.get("Content-Encoding") == "gzip":
            body = gzip.decompress(body)
    return [(topic, json.dumps(payload)) for topic, payload in map(normalize_rest_vessel, json.loads(body))]


def load_cards(feed: LiveFeed, wait_s: float = SNAPSHOT_RETRY_S) -> None:
    for attempt in range(1, SNAPSHOT_ATTEMPTS + 1):
        try:
            cards = fetch_cards(int(time.time() * 1000))
            break
        except (OSError, ValueError, TypeError, AttributeError) as exc:  # DNS pas prêt au démarrage, par exemple
            log.warning("Fiches initiales indisponibles, essai %d/%d (%s)", attempt, SNAPSHOT_ATTEMPTS, exc)
            time.sleep(wait_s)
    else:
        log.warning("Pas de fiches initiales : elles arriveront par le flux")
        return
    for topic, raw in cards:
        feed.on_payload(topic, raw)
    log.info("%d fiches de navires chargées", len(cards))


def make_client(feed: LiveFeed) -> mqtt.Client:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, transport="websockets")
    client.tls_set()                                  # certificat du serveur vérifié
    client.ws_set_options(path=MQTT_PATH)
    client.reconnect_delay_set(BACKOFF_START_S, BACKOFF_MAX_S)

    def on_connect(cli, _userdata, _flags, reason, _properties) -> None:
        if reason.is_failure:
            log.warning("Connexion refusée : %s", reason)
            return
        cli.subscribe(f"{TOPIC_ROOT}/#")              # à refaire après chaque reconnexion
        log.info("Connecté à Digitraffic, zone %s", feed.box)

    def on_disconnect(_cli, _userdata, _flags, reason, _properties) -> None:
        log.warning("Déconnecté (%s), reconnexion automatique", reason)

    def on_message(_cli, _userdata, message) -> None:
        try:
            feed.on_payload(message.topic, message.payload)
        except Exception:  # une exception ici tuerait le fil réseau de paho sans rien dire
            feed.stats.counts["handler_error"] += 1
            log.exception("Erreur de traitement (topic=%s)", message.topic)

    client.on_connect, client.on_disconnect, client.on_message = on_connect, on_disconnect, on_message
    return client


def run(stop: threading.Event) -> int:
    """Tourne jusqu'à l'arrêt demandé (0) ou jusqu'à un silence prolongé (1 : Docker relance)."""
    producer = make_producer(config.kafka_bootstrap())
    feed = LiveFeed(config.bbox(), producer)
    load_cards(feed)
    client = make_client(feed)
    client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=60)
    feed.last_message = time.monotonic()
    client.loop_start()
    try:
        while not stop.wait(1):
            feed.stats.report_if_due()
            if time.monotonic() - feed.last_message > SILENCE_TIMEOUT_S:
                log.error("Aucun message depuis %d s : redémarrage", SILENCE_TIMEOUT_S)
                return 1
        return 0
    finally:
        client.disconnect()
        client.loop_stop()
        log.info("Arrêt : %d message(s) non livré(s) après flush", producer.flush(10))


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s : %(message)s")
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    try:
        raise SystemExit(run(stop))
    except config.ConfigError as exc:
        log.error("%s", exc)
        raise SystemExit(2) from exc


if __name__ == "__main__":
    main()
