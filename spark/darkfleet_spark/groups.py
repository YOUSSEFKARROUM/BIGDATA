"""Conversions rapides entre pandas et Python pour les fonctions à état.

Spark appelle ces fonctions une fois par navire et par micro-lot, avec quelques lignes chacune.
`DataFrame.to_dict("records")` et `dataclasses.asdict` coûtaient alors plus cher que la détection
elle-même (9 à 13 ms par navire et par lot, machine chargée).
"""

from __future__ import annotations

from typing import Iterable, Iterator

import pandas as pd


def rows_of(batches: Iterable[pd.DataFrame], columns: list[str]) -> Iterator[dict]:
    """Lignes sous forme de dictionnaires, colonne par colonne (types Python natifs)."""
    for pdf in batches:
        for values in zip(*(pdf[column].tolist() for column in columns)):
            yield dict(zip(columns, values))
