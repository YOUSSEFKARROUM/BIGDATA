"""Référentiels géographiques : ports de la zone, pavillons (MID), distances, cellules H3."""

from __future__ import annotations

import h3
import pandas as pd
from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.functions import pandas_udf

EARTH_RADIUS_NM = 3440.065

# Ports de la zone (coordonnées approximatives, vérifiées sur les navires à quai du flux réel)
PORTS: list[tuple[str, float, float]] = [
    ("Kasnäs", 59.922, 22.412),       # bacs de l'archipel : manquait, 4 faux transbordements
    ("Hanko", 59.820, 22.970),
    ("Koverhar", 59.880, 23.220),
    ("Inkoo", 60.016, 23.915),
    ("Kantvik", 60.080, 24.380),
    ("Helsinki", 60.155, 24.940),
    ("Vuosaari", 60.210, 25.190),
    ("Kilpilahti", 60.300, 25.550),
    ("Loviisa", 60.410, 26.260),
    ("Kotka", 60.440, 26.930),
    ("Hamina", 60.530, 27.170),
    ("Vyborg", 60.710, 28.730),
    ("Vyssotsk", 60.620, 28.570),
    ("Primorsk", 60.340, 28.710),
    ("Kronstadt", 60.000, 29.770),
    ("Bronka", 59.930, 29.700),
    ("Saint-Pétersbourg", 59.910, 30.210),
    ("Oust-Louga", 59.680, 28.410),
    ("Oust-Louga nord", 59.770, 28.430),
    ("Sillamäe", 59.420, 27.750),
    ("Kunda", 59.520, 26.540),
    ("Muuga", 59.500, 24.960),
    ("Tallinn", 59.450, 24.770),
    ("Tallinn Kopli", 59.460, 24.660),
    ("Paldiski", 59.350, 24.050),
]

# Maritime Identification Digits (UIT) : sélection des pavillons fréquents dans la zone.
# Les MID absents sont classés « Autre ».
MID_TO_FLAG: dict[int, str] = {
    230: "Finlande", 276: "Estonie", 275: "Lettonie", 277: "Lituanie", 261: "Pologne",
    205: "Belgique", 231: "Îles Féroé", 250: "Irlande", 251: "Islande", 253: "Luxembourg",
    306: "Curaçao", 310: "Bermudes", 314: "Barbade", 319: "Îles Caïmans", 511: "Palaos", 518: "Îles Cook",
    419: "Inde", 574: "Viêt Nam", 610: "Bénin", 613: "Cameroun", 621: "Djibouti", 626: "Gabon",
    629: "Gambie", 632: "Guinée", 650: "Mozambique", 655: "Malawi", 669: "Eswatini", 671: "Togo",
    674: "Tanzanie", 677: "Tanzanie", 603: "Angola", 457: "Mongolie",
    242: "Maroc", 224: "Espagne", 225: "Espagne", 236: "Gibraltar", 605: "Algérie",
    226: "France", 227: "France", 228: "France", 247: "Italie", 263: "Portugal", 255: "Portugal (Madère)",
    237: "Grèce", 239: "Grèce", 240: "Grèce", 241: "Grèce", 271: "Turquie",
    215: "Malte", 229: "Malte", 248: "Malte", 249: "Malte", 256: "Malte",
    209: "Chypre", 210: "Chypre", 212: "Chypre",
    211: "Allemagne", 218: "Allemagne", 244: "Pays-Bas", 245: "Pays-Bas", 246: "Pays-Bas",
    232: "Royaume-Uni", 233: "Royaume-Uni", 234: "Royaume-Uni", 235: "Royaume-Uni",
    219: "Danemark", 220: "Danemark", 257: "Norvège", 258: "Norvège", 259: "Norvège",
    265: "Suède", 266: "Suède", 273: "Russie",
    351: "Panama", 352: "Panama", 353: "Panama", 354: "Panama", 355: "Panama",
    356: "Panama", 357: "Panama", 370: "Panama", 371: "Panama", 372: "Panama", 373: "Panama",
    636: "Libéria", 637: "Libéria", 538: "Îles Marshall", 311: "Bahamas",
    477: "Hong Kong", 563: "Singapour", 564: "Singapour", 565: "Singapour", 566: "Singapour",
    412: "Chine", 413: "Chine", 414: "Chine", 431: "Japon", 440: "Corée du Sud", 441: "Corée du Sud",
    338: "États-Unis", 366: "États-Unis", 367: "États-Unis", 368: "États-Unis", 369: "États-Unis",
    622: "Égypte", 672: "Tunisie", 642: "Libye", 667: "Sierra Leone", 620: "Comores",
    312: "Belize", 341: "Saint-Kitts-et-Nevis", 375: "Saint-Vincent", 376: "Saint-Vincent",
    377: "Saint-Vincent", 305: "Antigua-et-Barbuda", 304: "Antigua-et-Barbuda",
}


def haversine_nm(lat1: Column, lon1: Column, lat2: float, lon2: float) -> Column:
    """Distance orthodromique en milles nautiques (expression Spark, pas d'UDF)."""
    phi1, phi2 = F.radians(lat1), F.radians(F.lit(lat2))
    dphi = F.radians(F.lit(lat2) - lat1)
    dlmb = F.radians(F.lit(lon2) - lon1)
    a = F.sin(dphi / 2) ** 2 + F.cos(phi1) * F.cos(phi2) * F.sin(dlmb / 2) ** 2
    return F.lit(2 * EARTH_RADIUS_NM) * F.asin(F.sqrt(a))


def nearest_port(lat: Column, lon: Column) -> Column:
    """Struct (dist, name) du port le plus proche : le minimum d'un tableau de structs
    compare d'abord le premier champ, donc la distance."""
    candidates = [
        F.struct(haversine_nm(lat, lon, plat, plon).alias("dist"), F.lit(name).alias("name"))
        for name, plat, plon in PORTS
    ]
    return F.array_min(F.array(*candidates))


def flag_of(mid: Column) -> Column:
    mapping = F.create_map(*[x for kv in MID_TO_FLAG.items() for x in (F.lit(kv[0]), F.lit(kv[1]))])
    return F.coalesce(mapping[mid], F.lit("Autre"))


def _h3_udf(resolution: int):
    @pandas_udf(T.StringType())
    def cell(lat: pd.Series, lon: pd.Series) -> pd.Series:
        return pd.Series(
            [h3.latlng_to_cell(a, b, resolution) for a, b in zip(lat, lon)], index=lat.index
        )

    return cell


h3_r7 = _h3_udf(7)
h3_r9 = _h3_udf(9)
