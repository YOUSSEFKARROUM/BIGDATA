"""Configuration lue dans les variables d'environnement, validée au démarrage."""

from __future__ import annotations

import os
from dataclasses import dataclass

TOPIC_POSITIONS = "ais.raw"
TOPIC_STATIC = "ais.static"

DEFAULT_BBOX = "59.0,22.5,60.8,30.3"  # golfe de Finlande, de Hanko à Saint-Pétersbourg


class ConfigError(ValueError):
    """Configuration absente ou invalide."""


@dataclass(frozen=True)
class BoundingBox:
    lat_min: float
    lon_min: float
    lat_max: float
    lon_max: float

    def contains(self, lat: float, lon: float, margin: float = 0.0) -> bool:
        return (self.lat_min - margin <= lat <= self.lat_max + margin
                and self.lon_min - margin <= lon <= self.lon_max + margin)


def parse_bbox(text: str) -> BoundingBox:
    parts = [p.strip() for p in text.split(",")]
    if len(parts) != 4:
        raise ConfigError(f"AIS_BBOX doit contenir 4 nombres, reçu : {text!r}")
    try:
        lat_min, lon_min, lat_max, lon_max = (float(p) for p in parts)
    except ValueError as exc:
        raise ConfigError(f"AIS_BBOX contient une valeur non numérique : {text!r}") from exc
    if not (-90 <= lat_min < lat_max <= 90):
        raise ConfigError(f"Latitudes invalides dans AIS_BBOX : {text!r}")
    if not (-180 <= lon_min < lon_max <= 180):
        raise ConfigError(f"Longitudes invalides dans AIS_BBOX : {text!r}")
    return BoundingBox(lat_min, lon_min, lat_max, lon_max)


def kafka_bootstrap() -> str:
    return os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094")


def bbox() -> BoundingBox:
    return parse_bbox(os.environ.get("AIS_BBOX", DEFAULT_BBOX))
