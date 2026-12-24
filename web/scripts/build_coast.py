"""Trait de côte du golfe de Finlande, découpé dans GSHHG (Wessel et Smith, licence LGPL).

Entrée : le paquet Python basemap-data-hires (fichiers gshhs_f.dat et gshhsmeta_f.dat, pleine résolution).
Usage  : python web/scripts/build_coast.py basemap_data_hires-2.0.0-py3-none-any.whl web/public/coast.json
"""

from __future__ import annotations

import json
import sys
import zipfile

import numpy as np
from shapely import clip_by_rect, make_valid
from shapely.geometry import Polygon, box, mapping
from shapely.ops import unary_union

AREA = box(18.5, 57.0, 34.5, 62.8)       # un peu plus large que la zone affichable
FOLDER = "mpl_toolkits/basemap_data/"
TOLERANCE_DEG = 0.0004                   # environ 25 à 45 m
MIN_ISLAND_KM2 = 0.06
MIN_LAKE_DEG2 = 0.003                    # environ 20 km²
MAINLAND_DEG2 = 0.05
LAND, LAKE = 1, 2


def polygons(wheel: str, kind: int) -> list[Polygon]:
    with zipfile.ZipFile(wheel) as archive:
        meta = archive.read(FOLDER + "gshhsmeta_f.dat").decode().splitlines()
        data = archive.read(FOLDER + "gshhs_f.dat")
    found = []
    for line in meta:
        fields = line.split()
        area, south, north, start, size = float(fields[1]), float(fields[3]), float(fields[4]), int(fields[5]), int(fields[6])
        if int(fields[0]) != kind or area < MIN_ISLAND_KM2 or north < AREA.bounds[1] or south > AREA.bounds[3]:
            continue
        points = np.frombuffer(data, dtype="<f4", count=size // 4, offset=start).reshape(-1, 2).astype(float)
        if len(points) < 4 or points[:, 0].max() < AREA.bounds[0] or points[:, 0].min() > AREA.bounds[2]:
            continue
        # Découpe rapide d'abord : réparer l'Eurasie entière (1,2 million de points) prend des minutes.
        clipped = make_valid(clip_by_rect(Polygon(points), *AREA.bounds))
        if not clipped.is_empty:
            found.append(clipped)
    return found


def main(wheel: str, target: str) -> None:
    lakes = unary_union([p.simplify(TOLERANCE_DEG) for p in polygons(wheel, LAKE) if p.area > MIN_LAKE_DEG2])
    parts = []
    for land in polygons(wheel, LAND):
        shape = land.simplify(TOLERANCE_DEG)
        if shape.area > MAINLAND_DEG2:      # seules les grandes terres ont des lacs visibles à cette échelle
            shape = make_valid(shape).difference(lakes)
        parts += [p for p in getattr(shape, "geoms", [shape]) if p.geom_type == "Polygon" and not p.is_empty]
    features = [{"type": "Feature", "properties": {}, "geometry": json.loads(
        json.dumps(mapping(p)), parse_float=lambda v: round(float(v), 4))} for p in parts]
    with open(target, "w", encoding="utf-8") as file:
        json.dump({"type": "FeatureCollection", "features": features}, file, separators=(",", ":"))
    print(f"{len(features)} terres et îles")


if __name__ == "__main__":
    main(*sys.argv[1:3])
