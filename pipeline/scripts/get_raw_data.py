"""Unzip the Maven Toy Store CSV files into pipeline/data/raw.

The CSVs are too big to keep in git one by one, so the repo keeps the zip
("Toy Store E-Commerce Database.zip") at its root. Run this once after cloning.
"""
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ZIP = ROOT.parent / "Toy Store E-Commerce Database.zip"
RAW = ROOT / "data" / "raw"
RAW.mkdir(parents=True, exist_ok=True)

with zipfile.ZipFile(ZIP) as z:
    for member in z.namelist():
        name = Path(member).name
        if name.endswith(".csv"):
            (RAW / name).write_bytes(z.read(member))
            print("extracted", name)
