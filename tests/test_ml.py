"""Critères de l'étape 2, lus dans docs/metrics/eval_<dataset>.json."""
import json
import os
from pathlib import Path

from common import config

DATASET = os.environ.get("DATASET", "small")


def _eval():
    path = Path(config.paths(DATASET)["metrics"], f"eval_{DATASET}.json")
    return json.loads(path.read_text(encoding="utf-8"))


def test_als_bat_les_baselines():
    c = _eval()["criteres"]
    assert c["als_bat_moyenne_globale"] and c["als_bat_moyenne_film"]


def test_top10_bat_la_popularite():
    assert _eval()["criteres"]["top10_bat_popularite"]


def test_modele_recharge_identique():
    assert _eval()["ecart_rechargement"] < 1e-6
