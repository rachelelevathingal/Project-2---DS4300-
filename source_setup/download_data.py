"""
Make sure the raw source files are in data/ before Step 2 loads them.

- WDI is too big for GitHub, so it is downloaded from the World Bank if missing.
- HDI and REST Countries are small and committed to the repo (the REST Countries pages
  need an API key to re-download, so the committed snapshot is the source of record).

Safe to re-run: files that already exist are left alone.
"""
import shutil
import tempfile
import urllib.request
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"

WDI_URL = "https://databank.worldbank.org/data/download/WDI_CSV.zip"
WDI_DIR = DATA / "wdi" / "WDI_CSV"
WDI_FILES = ["WDICSV.csv", "WDICountry.csv", "WDISeries.csv"]

REQUIRED = [
    DATA / "hdi" / "HDR26_Composite_indices_complete_time_series.csv",
    DATA / "countries" / "countries_page1.json",
    DATA / "countries" / "countries_page2.json",
    DATA / "countries" / "countries_page3.json",
]


def ensure_wdi():
    if (WDI_DIR / "WDICSV.csv").exists():
        print("WDI: already present")
        return
    print(f"WDI: downloading {WDI_URL} (large file, takes a few minutes)...")
    WDI_DIR.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(suffix=".zip") as tmp:
        with urllib.request.urlopen(WDI_URL) as resp:
            shutil.copyfileobj(resp, tmp)
        tmp.flush()
        with zipfile.ZipFile(tmp.name) as z:
            for member in z.namelist():
                name = Path(member).name
                if name in WDI_FILES:
                    with z.open(member) as src, open(WDI_DIR / name, "wb") as dst:
                        shutil.copyfileobj(src, dst)
                    print(f"WDI: extracted {name}")
    if not (WDI_DIR / "WDICSV.csv").exists():
        raise SystemExit("WDI download finished but WDICSV.csv was not in the zip")


def check_required():
    missing = [str(p.relative_to(ROOT)) for p in REQUIRED if not p.exists()]
    if missing:
        raise SystemExit(
            "Missing source files (they should come with the repo):\n  "
            + "\n  ".join(missing)
            + "\nRun `git pull`, or see the README for where to download them."
        )
    print("HDI and REST Countries: present")


if __name__ == "__main__":
    ensure_wdi()
    check_required()
    print("All source files ready.")