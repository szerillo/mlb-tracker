#!/usr/bin/env python3
"""Cache 2026 final scores from the public MLB statsapi for the BARTOLO results strip (D3, Dec 16).

For every date that has stored expected runs (data/archive/<date>/sheet_projections.json, plus any
data/sheet_projections_prefp_2026/<date>.json recovered from repo history) this saves the raw
statsapi schedule (with linescore) to data/finals_statsapi_2026/<date>.json, so
scripts/build_results_strip_2026.py can join finals by game_pk fully offline.

  python scripts/fetch_finals_statsapi_2026.py            # fetch dates not cached yet
  python scripts/fetch_finals_statsapi_2026.py --force    # re-fetch everything

Raw responses are stored untouched (only re-serialised compactly). No interpretation happens here;
postponed / suspended handling lives in the build script.
"""
import json, sys, time, urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
OUT = DATA / "finals_statsapi_2026"
URL = ("https://statsapi.mlb.com/api/v1/schedule?sportId=1&date={d}"
       "&gameType=S,R,F,D,L,W,A&hydrate=linescore")


def dates():
    ds = {p.parent.name for p in (DATA / "archive").glob("2026-*/sheet_projections.json")}
    ds |= {p.stem for p in (DATA / "sheet_projections_prefp_2026").glob("2026-*.json")}
    if "--extra-dates" in sys.argv:  # e.g. dates printed by recover_sheet_projections_prefp_2026.py --list-dates
        ds |= {a for s in sys.argv[sys.argv.index("--extra-dates") + 1:] for a in s.split() if a.startswith("2026-")}
    return sorted(ds)


def main():
    force = "--force" in sys.argv
    OUT.mkdir(parents=True, exist_ok=True)
    n = 0
    for d in dates():
        f = OUT / f"{d}.json"
        if f.exists() and not force:
            continue
        for attempt in range(3):
            try:
                with urllib.request.urlopen(URL.format(d=d), timeout=30) as r:
                    raw = json.load(r)
                break
            except Exception as e:  # fail loud after 3 tries
                if attempt == 2:
                    raise SystemExit(f"statsapi fetch failed for {d}: {e}")
                time.sleep(2 * (attempt + 1))
        raw.pop("copyright", None)
        f.write_text(json.dumps({"fetched_from": URL.format(d=d), "date": d, "raw": raw},
                                separators=(",", ":"), sort_keys=True))
        n += 1
        time.sleep(0.3)
    print(f"fetched {n} new dates into {OUT.relative_to(ROOT)} ({len(dates())} dates wanted)")


if __name__ == "__main__":
    main()
