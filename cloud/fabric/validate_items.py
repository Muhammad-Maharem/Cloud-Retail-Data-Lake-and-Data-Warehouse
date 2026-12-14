"""Check the Fabric item definitions exported by export_items.ps1 (cloud/fabric/items).

Every item folder (name.Type) must carry a .platform file whose metadata matches the folder,
every .json/.ipynb file must parse, and nothing may point at someone's own machine.
Runs in CI; an empty or missing items folder passes, so the check is safe before the first export.
"""
import json
import re
import sys
from pathlib import Path

ITEMS = Path(__file__).resolve().parent / "items"
LOCAL_PATH = re.compile(r"[A-Za-z]:\\\\?Users\\\\?|/home/[a-z]|/Users/[A-Za-z]")


def main():
    if not ITEMS.exists() or not any(ITEMS.iterdir()):
        print("no exported Fabric items yet (run cloud/fabric/export_items.ps1)")
        return 0
    errors, counts = [], {}
    item_dirs = [d for d in ITEMS.rglob("*") if d.is_dir() and "." in d.name and not d.name.startswith(".")
                 and (d / ".platform").exists()]
    for d in sorted(item_dirs):
        name, _, kind = d.name.rpartition(".")
        try:
            meta = json.loads((d / ".platform").read_text(encoding="utf-8"))["metadata"]
            if meta.get("type") != kind:
                errors.append(f"{d.name}: .platform says type {meta.get('type')!r}")
            if meta.get("displayName") != name:
                errors.append(f"{d.name}: .platform says displayName {meta.get('displayName')!r}")
        except (ValueError, KeyError) as e:
            errors.append(f"{d.name}/.platform: {e}")
        counts[kind] = counts.get(kind, 0) + 1
    for f in ITEMS.rglob("*"):
        if not f.is_file():
            continue
        rel = f.relative_to(ITEMS)
        if f.suffix in (".json", ".ipynb") or f.name == ".platform":
            try:
                json.loads(f.read_text(encoding="utf-8-sig"))
            except ValueError as e:
                errors.append(f"{rel}: not valid JSON ({e})")
        if f.suffix in (".json", ".ipynb", ".py", ".tmdl", ".sql", ".kql", ".platform", ".pbir", ".pbism", ""):
            text = f.read_text(encoding="utf-8", errors="ignore")
            if LOCAL_PATH.search(text):
                errors.append(f"{rel}: contains a path on someone's own computer")
    if not item_dirs:
        errors.append("items folder has files but no item folders with a .platform file")
    for e in errors:
        print("ERROR", e)
    summary = ", ".join(f"{n} {k}" for k, n in sorted(counts.items()))
    print(f"{len(item_dirs)} Fabric items checked ({summary}), {len(errors)} problems")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
