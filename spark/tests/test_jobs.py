"""Garde-fous sur les points d'entrée des applications Spark.

Régression (jour 4) : un déplacement de code avait supprimé `if __name__ == "__main__": main()`
de clean_enrich.py ; le conteneur se terminait en silence (code 0) et redémarrait en boucle.
"""

import ast
from pathlib import Path

import pytest

JOBS = sorted((Path(__file__).parent.parent / "jobs").glob("*.py"))


@pytest.mark.parametrize("job", JOBS, ids=lambda p: p.name)
def test_job_defines_main_and_calls_it(job):
    tree = ast.parse(job.read_text(encoding="utf-8"))
    assert any(isinstance(n, ast.FunctionDef) and n.name == "main" for n in tree.body)
    guards = [n for n in tree.body if isinstance(n, ast.If) and "__main__" in ast.unparse(n.test)]
    assert guards and "main()" in ast.unparse(guards[0])


def test_jobs_import(spark):
    """Les modules se chargent (imports, constantes) sans lancer de requête."""
    import importlib.util

    for job in JOBS:
        spec = importlib.util.spec_from_file_location(job.stem, job)
        spec.loader.exec_module(importlib.util.module_from_spec(spec))
