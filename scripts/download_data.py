"""Télécharge MovieLens dans data/raw : python3 scripts/download_data.py small|25m"""
import sys
import urllib.request
import zipfile
from pathlib import Path

NAMES = {"small": "ml-latest-small", "25m": "ml-25m"}
RAW = Path(__file__).resolve().parents[1] / "data" / "raw"

name = NAMES[sys.argv[1] if len(sys.argv) > 1 else "small"]
RAW.mkdir(parents=True, exist_ok=True)
archive = RAW / f"{name}.zip"
urllib.request.urlretrieve(f"https://files.grouplens.org/datasets/movielens/{name}.zip", archive)
with zipfile.ZipFile(archive) as z:
    z.extractall(RAW)
archive.unlink()
print("OK :", RAW / name)
