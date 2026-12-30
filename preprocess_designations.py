#!/usr/bin/env python3
"""Summarise other_designations.geojson into the small file the site loads.

The full boundaries are about 15 MB, but the site only needs each designation's
centre point, extent and area. Run this again after changing the GeoJSON.
"""
import json
import math

SRC_PATH = "data/other_designations.geojson"
OUT_PATH = "data/other_designations.json"
EARTH_RADIUS_M = 6371000


def points(coords):
    """Yield every [lng, lat] pair in a nested coordinate list."""
    if isinstance(coords[0], (int, float)):
        yield coords
    else:
        for part in coords:
            yield from points(part)


def ring_area_ha(ring):
    """Approximate area of a ring in hectares."""
    total = 0
    for a, b in zip(ring, ring[1:] + ring[:1]):
        total += math.radians(b[0] - a[0]) * (
            2 + math.sin(math.radians(a[1])) + math.sin(math.radians(b[1])))
    return abs(total) * EARTH_RADIUS_M ** 2 / 2 / 10000


def main():
    with open(SRC_PATH, encoding="utf-8") as f:
        geojson = json.load(f)

    # A designation can be split over several features, so group them by code
    sites = {}
    for feature in geojson["features"]:
        props, geometry = feature["properties"], feature["geometry"]
        site = sites.setdefault(props["code"], {
            "name": props.get("name") or "Unknown",
            "type": props.get("designation_type") or "Other",
            "points": [], "area": 0,
        })
        site["points"].extend(points(geometry["coordinates"]))
        polygons = {"Polygon": [geometry["coordinates"]],
                    "MultiPolygon": geometry["coordinates"]}[geometry["type"]]
        for polygon in polygons:
            site["area"] += ring_area_ha(polygon[0])
            site["area"] -= sum(ring_area_ha(hole) for hole in polygon[1:])

    output = []
    for code, site in sites.items():
        lngs = [p[0] for p in site["points"]]
        lats = [p[1] for p in site["points"]]
        output.append({
            "name": site["name"],
            "designationType": site["type"],
            "code": code,
            "lat": round(sum(lats) / len(lats), 5),
            "lng": round(sum(lngs) / len(lngs), 5),
            "bbox": [round(v, 5) for v in (min(lngs), min(lats), max(lngs), max(lats))],
            "area": round(site["area"]),
        })

    with open(OUT_PATH, "w", encoding="utf-8") as f:
        json.dump(output, f, ensure_ascii=False, separators=(",", ":"))
    print(f"Wrote {len(output)} designations to {OUT_PATH}")


if __name__ == "__main__":
    main()
