"""Download public openFDA data to data/raw/ as JSON lines.

- Drug shortages: https://api.fda.gov/drug/shortages.json
- Drug recalls (enforcement reports): https://api.fda.gov/drug/enforcement.json

No API key or account needed. Standard library only (no installs).
Usage:  python scripts/download_openfda.py
Then upload data/raw/*.jsonl to /Volumes/ankita_behera/pharma_scm/raw/openfda/
"""
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

OUT_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"
PAGE = 1000
MAX_SKIP = 25000  # openFDA hard limit for skip-based paging

SOURCES = {
    "shortages": "https://api.fda.gov/drug/shortages.json",
    # Recalls since 2019 keeps us under the 25k paging limit
    "recalls": "https://api.fda.gov/drug/enforcement.json?search=report_date:[20190101+TO+20261231]",
}


def fetch(url: str) -> dict:
    req = urllib.request.Request(url, headers={"User-Agent": "pharma-scm-hackathon/1.0"})
    for attempt in range(4):
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            if e.code == 404:  # openFDA returns 404 when skip passes the last record
                return {"results": []}
            if attempt == 3:
                raise
        except urllib.error.URLError:
            if attempt == 3:
                raise
        time.sleep(2 * (attempt + 1))
    return {"results": []}


def download(name: str, base_url: str) -> int:
    sep = "&" if "?" in base_url else "?"
    out = OUT_DIR / f"{name}.jsonl"
    n = 0
    with out.open("w", encoding="utf-8") as f:
        skip = 0
        while skip <= MAX_SKIP:
            data = fetch(f"{base_url}{sep}limit={PAGE}&skip={skip}")
            rows = data.get("results", [])
            if not rows:
                break
            for r in rows:
                f.write(json.dumps(r) + "\n")
            n += len(rows)
            total = data.get("meta", {}).get("results", {}).get("total")
            print(f"  {name}: {n}/{total}")
            if total is not None and n >= total:
                break
            skip += PAGE
            time.sleep(0.3)  # be polite: openFDA allows 240 req/min without a key
    print(f"{name}: wrote {n} records -> {out}")
    return n


if __name__ == "__main__":
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    total = sum(download(k, v) for k, v in SOURCES.items())
    sys.exit(0 if total > 0 else 1)
