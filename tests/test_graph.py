"""Validation de l'étape 4."""
import os
from pathlib import Path

from common import config

DATASET = os.environ.get("DATASET", "small")


def test_resultats_sauvegardes():
    folder = Path(config.paths(DATASET)["gold"], "graph")
    for name in ("vertices", "edges", "pagerank", "communities", "components"):
        assert (folder / name / "_SUCCESS").exists(), name


def test_rapport():
    text = Path(config.ROOT, "docs", "graph_report.md").read_text(encoding="utf-8")
    assert "Tableau communautés x genres" in text and "PageRank" in text
