#!/usr/bin/env python3
"""Build data/bathing_water.json from SEPA's published bathing water data.

Run from the repository root, once a year after SEPA publishes new ratings in
November:  python3 preprocess_bathing.py

Sources
  - SEPA map service: list of bathing waters, current rating, exact location
  - SEPA results page for each one: rating history and latest season's samples
  - SEPA data download (CSV_PATH): earlier seasons' samples, litter and sewage debris
  - MapIt: council, constituency and region boundaries

Ratings are always SEPA's own. Nothing here calculates a rating. The script stops
without writing if the map service and a results page disagree.

After running it, update the dates typed in index.html and
aboutbathingwaterquality.html, and check NOTES below still applies.
"""
import csv
import html
import json
import math
import re
import urllib.parse
import urllib.request
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

CSV_PATH = "data/Bathing Waters Application - All data 2005 - present.csv"
OUT_PATH = "data/bathing_water.json"
POINTS_URL = ("https://map.sepa.org.uk/server/rest/services/Open/Environmental_Monitoring/"
              "MapServer/1/query?where=1%3D1&outFields=*&outSR=4326&f=geojson")
RESULTS_URL = "https://bathingwaters.sepa.org.uk/locations-and-results/results/?location="
MAPIT_URL = "https://mapit.mysociety.org/area/{}.geojson?simplify_tolerance=0.0002"
RATINGS = {"Excellent", "Good", "Sufficient", "Poor"}
PAST_SEASONS = 5
# SEPA's single-sample guide levels for E. coli and enterococci (also in bathing-water.js)
LIMITS = {"Inland": (1000, 400), "Coastal": (500, 200)}

# SEPA spells these differently in the map service and the data download
NAMES = {
    "Barassie": "Barassie Bay",
    "Wardie Bay": "Wardie Beach",
    "Ballachulish Penninsula": "Ballachulish Peninsula",
}

# Extra facts SEPA has published about one bathing water. Check these every year.
NOTES = {
    "Kinghorn (Harbour Beach)": (
        "SEPA announced permanent advice against bathing here in November 2026, after a "
        "fifth Poor rating in a row. It stops being a designated bathing water until its "
        "quality improves."
    ),
}


def get(url, headers=None):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0", **(headers or {})})
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                return r.read().decode("utf-8")
        except OSError:
            if attempt == 2:
                raise


def table_rows(page, table_id):
    """Cell text for each body row of one table on a SEPA results page."""
    table = re.search(rf'<table id="{table_id}".*?</table>', page, re.S)
    if not table:
        return []
    rows = re.findall(r"<tr>(.*?)</tr>", table.group(0), re.S)
    cells = [[html.unescape(re.sub(r"<[^>]+>", "", c)).strip()
              for c in re.findall(r"<td>(.*?)</td>", row, re.S)] for row in rows]
    return [c for c in cells if c]


def count(text):
    """A bacteria count. Results below the detection limit, such as '<10', use the limit."""
    text = text.replace(",", "").strip().lstrip("<> ")
    return int(float(text)) if text else None


def read_results(location):
    page = get(RESULTS_URL + str(location))
    samples = []
    for date, ecoli, enterococci in table_rows(page, "tblSampleResults"):
        day = datetime.strptime(date, "%d %B %Y").strftime("%Y-%m-%d")
        samples.append([day, count(ecoli), count(enterococci)])
    history = {year: r for year, r in table_rows(page, "tblHistoricClassifications") if r in RATINGS}
    return {"samples": sorted(samples), "history": history}


def read_seasons(latest):
    """For each site and season: samples, E. coli and enterococci results above the guide
    level, and samples with litter and with sewage debris (traces included).

    Only samples SEPA used for ratings count. It discounts some, for example when it had
    warned bathers of a pollution event, and its results pages leave those out too."""
    with open(CSV_PATH, encoding="utf-16") as f:
        rows = list(csv.DictReader(f, delimiter="\t"))
    medium, seasons = {}, defaultdict(lambda: defaultdict(lambda: [0, 0, 0, 0, 0]))
    for row in rows:
        name, date = row["Bathing water"].strip(), row["Date"].strip()
        if not name or not date:
            continue
        medium[name] = row["Medium"].strip()
        year = date.split()[-1]
        if int(year) <= latest - 1 - PAST_SEASONS or row["Sample status"].strip() != "Classification":
            continue
        tally = seasons[name][year]
        tally[0] += 1
        for i, col in ((1, "E. coli"), (2, "IE")):
            value = count(row[col] or "")
            tally[i] += value is not None and value > LIMITS[medium[name]][i - 1]
        for i, col in ((3, "Litter & Non-Sewage Solids"), (4, "Sewage Solids")):
            words = {w.strip().lower() for w in (row[col] or "").split(",")} - {"", "none"}
            tally[i] += bool(words)
    return medium, seasons


def rings(geo):
    if geo["type"] == "Polygon":
        return geo["coordinates"]
    if geo["type"] == "MultiPolygon":
        return [r for p in geo["coordinates"] for r in p]
    return [r for g in geo["geometries"] for r in rings(g)]


def distance(x, y, area):
    """Distance in km from a point to an area, or 0 inside it. Beaches often sit just offshore."""
    k = math.cos(math.radians(y))
    inside, best = False, float("inf")
    for ring in area:
        for (x1, y1), (x2, y2) in zip(ring, ring[1:]):
            if (y1 > y) != (y2 > y) and x < (x2 - x1) * (y - y1) / (y2 - y1) + x1:
                inside = not inside
            ax, ay, dx, dy = (x1 - x) * k, y1 - y, (x2 - x1) * k, y2 - y1
            length = dx * dx + dy * dy
            t = max(0, min(1, -(ax * dx + ay * dy) / length)) if length else 0
            best = min(best, math.hypot(ax + t * dx, ay + t * dy))
    return 0 if inside else best * 111.2


def read_boundaries():
    with open("index.html", encoding="utf-8") as f:
        key = re.search(r'MAPIT_API_KEY: "([^"]+)"', f.read()).group(1)
    with open("data/regions.json") as f:
        groups = json.load(f)
    with ThreadPoolExecutor(4) as pool:
        ids = [a["id"] for areas in groups.values() for a in areas]
        shapes = dict(zip(ids, pool.map(
            lambda i: rings(json.loads(get(MAPIT_URL.format(i), {"X-Api-Key": key}))), ids)))
    return [[(a["id"], shapes[a["id"]]) for a in areas] for areas in groups.values()]


def main():
    points = json.loads(get(POINTS_URL))["features"]
    locations = [int(urllib.parse.parse_qs(urllib.parse.urlparse(
        p["properties"]["bw_url"]).query)["location"][0]) for p in points]
    with ThreadPoolExecutor(4) as pool:
        results = list(pool.map(read_results, locations))
    season = max(p["properties"]["year"] for p in points)
    medium, seasons = read_seasons(season)
    boundaries = read_boundaries()

    sites, problems = [], []
    for point, location, result in zip(points, locations, results):
        props = point["properties"]
        name = NAMES.get(props["description"], props["description"])
        rating = props["class_description"]
        lng, lat = point["geometry"]["coordinates"]
        if rating not in RATINGS or result["history"].get(str(season)) != rating:
            problems.append(f"{name}: map says {rating}, results page says {result['history'].get(str(season))}")
        if name not in medium:
            print(f"Not in the data download, so no earlier seasons: {name}")
        areas = []
        for group in boundaries:
            km, area = min((distance(lng, lat, shape), area) for area, shape in group)
            areas.append(area)
            if km > 1:
                problems.append(f"{name}: {km:.1f} km from its nearest area {area}")
        site = {
            "id": location,
            "name": name,
            "lat": round(lat, 5),
            "lng": round(lng, 5),
            "medium": medium.get(name, "Coastal"),
            "areas": areas,
            "rating": rating,
            "history": dict(sorted(result["history"].items())),
            "samples": [s for s in result["samples"] if s[0].startswith(str(season))],
            "seasons": {y: seasons[name][y] for y in sorted(seasons[name])} if name in seasons else {},
        }
        if name in NOTES:
            site["note"] = NOTES[name]
        sites.append(site)

    if problems:
        raise SystemExit("Not written:\n" + "\n".join(problems))
    sites.sort(key=lambda s: s["name"])
    first = min(int(y) for s in sites for y in s["history"])
    with open(OUT_PATH, "w", encoding="utf-8") as f:
        json.dump({"season": season, "firstYear": first, "sites": sites}, f, separators=(",", ":"))
    print(f"Wrote {len(sites)} bathing waters, season {season}:", dict(Counter(s["rating"] for s in sites)))


if __name__ == "__main__":
    main()
