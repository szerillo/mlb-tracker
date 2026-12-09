"""2026 regular-season final scores from the MLB Stats API (one request per month). Output finals_2026.json."""
import json, urllib.request, datetime, sys
out = {}
for m0, m1 in [("03-20", "03-31"), ("04-01", "04-30"), ("05-01", "05-31"), ("06-01", "06-30"), ("07-01", "07-31"), ("08-01", "08-31"), ("09-01", "09-30"), ("10-01", "10-05")]:
    u = f"https://statsapi.mlb.com/api/v1/schedule?sportId=1&gameType=R&startDate=2026-{m0}&endDate=2026-{m1}&fields=dates,date,games,gamePk,status,detailedState,teams,away,home,score,team,abbreviation,id,name,scheduledInnings"
    d = json.load(urllib.request.urlopen(u, timeout=60))
    for day in d.get("dates", []):
        for g in day["games"]:
            if g["status"]["detailedState"] not in ("Final", "Completed Early", "Game Over"): continue
            a, h = g["teams"]["away"], g["teams"]["home"]
            if "score" not in a or "score" not in h: continue
            out[str(g["gamePk"])] = dict(date=day["date"], away=a["team"]["name"], home=h["team"]["name"], away_runs=a["score"], home_runs=h["score"], state=g["status"]["detailedState"])
json.dump(out, open(sys.argv[1], "w"))
print("start", datetime.datetime.now(datetime.UTC).isoformat(), "games", len(out))
