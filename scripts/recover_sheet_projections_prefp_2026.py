#!/usr/bin/env python3
"""Recover pre-July 2026 expected runs from git history of data/sheet_projections.json (D3, Dec 16).

Why: data/archive/<date>/sheet_projections.json (the live-locked daily copy) only starts Jul 2. But the
live file data/sheet_projections.json (Sean's Google Sheet GAME UPLOADER numbers) was committed many
times a day from Jun 22 (plus three manual uploads Jun 3, Jun 4, Jun 8). Those commits are the SAME
model's numbers, written before the games.

Rule (no leakage): for each game we take the LAST committed version of the file whose commit time is
strictly BEFORE that game's first pitch (statsapi gameDate), for the file's own "date". Versions
committed after first pitch are never used. Nothing is re-computed; values are copied as committed.

Why not re-run the model on data/archive/<date>/pregame_inputs.json instead: (1) those files hold the
site's own JS pregame model (computePregame, spec v9), not Sean's sheet numbers the strip shows, so it
would mix two models in one hit rate; (2) only May 30 - Jul 1 exist before July; (3) the archived copy
of each day is the LAST overwrite of the day, written after first pitch (e.g. Jun 10 written 02:58Z
Jun 11, first pitch 17:10Z Jun 10), so re-running on it "as archived" could leak in-day updates.

Output: data/sheet_projections_prefp_2026/<date>.json  (keyed by game_pk, plus per-game provenance).
Needs: a git checkout with history (blob:none partial clones fetch the blobs on demand) and the
statsapi cache data/finals_statsapi_2026/<date>.json for first-pitch times
(run scripts/fetch_finals_statsapi_2026.py --extra-dates first).
  python scripts/recover_sheet_projections_prefp_2026.py --list-dates   # dates history can cover
  python scripts/recover_sheet_projections_prefp_2026.py                # write the files
"""
import json, subprocess, sys, datetime as dt
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
OUT = DATA / "sheet_projections_prefp_2026"
LIVE_ARCHIVE_START = "2026-07-02"  # first day with data/archive/<date>/sheet_projections.json
PATH = "data/sheet_projections.json"


def git(*a):
    return subprocess.run(["git", *a], cwd=ROOT, capture_output=True, text=True, check=True).stdout


def ts(s):
    return dt.datetime.fromisoformat(s.replace("Z", "+00:00"))


def versions():
    """All committed versions of the live file, grouped by the file's own date (pre-archive dates only)."""
    out = defaultdict(list)
    for line in git("log", "--format=%H %cI", "--before=2026-07-03", "--", PATH).split("\n"):
        if not line.strip():
            continue
        sha, when = line.split()
        try:
            j = json.loads(git("show", f"{sha}:{PATH}"))
        except (subprocess.CalledProcessError, json.JSONDecodeError):
            continue
        d = j.get("date")
        if d and d < LIVE_ARCHIVE_START:
            out[d].append((ts(when), sha, j))
    return out


def first_pitch(d):
    f = DATA / "finals_statsapi_2026" / f"{d}.json"
    if not f.exists():
        raise SystemExit(f"missing statsapi cache for {d}: run fetch_finals_statsapi_2026.py --extra-dates {d}")
    raw = json.loads(f.read_text())["raw"]
    return {str(g["gamePk"]): ts(g["gameDate"]) for x in raw.get("dates", []) for g in x["games"]}


def main():
    vs = versions()
    if "--list-dates" in sys.argv:
        print(" ".join(sorted(vs)))
        return
    OUT.mkdir(parents=True, exist_ok=True)
    tot = 0
    for d in sorted(vs):
        fp = first_pitch(d)
        games, late = {}, 0
        for when, sha, j in sorted(vs[d], key=lambda x: x[0]):  # oldest -> newest; later pre-pitch versions win
            for pk, g in j.get("games", {}).items():
                if g.get("away_runs") is None or g.get("home_runs") is None:
                    continue
                if pk not in fp:
                    continue  # not on that date's MLB schedule: never guess
                if when >= fp[pk]:
                    late += 1
                    continue
                games[pk] = dict(g, prefp_commit=sha[:9], prefp_committed_at=when.isoformat(),
                                 first_pitch=fp[pk].isoformat())
        if not games:
            continue
        (OUT / f"{d}.json").write_text(json.dumps({
            "date": d,
            "source": "recovered from git history of data/sheet_projections.json (Sean's sheet, GAME UPLOADER); "
                      "per game the last version committed before first pitch",
            "provenance": "history-recovered (not the live-locked daily archive)",
            "n_games": len(games), "games": games,
        }, indent=1, sort_keys=True))
        tot += len(games)
        print(f"{d}: {len(games)} games recovered pre-first-pitch ({late} game-versions dropped: committed after first pitch)")
    print(f"total {tot} games")


if __name__ == "__main__":
    main()
