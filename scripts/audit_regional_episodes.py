"""Audit regional P95, episode days, and space-time connected components."""

from collections import Counter, defaultdict
import csv
from datetime import date
import json
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds

ROOT = Path("docs/data")
CLEAN = ROOT / "clean"
CASES = [(50, 6), (75, 12), (100, 12), (150, 24)]
NORTH = {
    "Đồng bằng sông Hồng",
    "Trung du và miền núi phía Bắc",
    "Bắc Trung Bộ và Duyên hải miền Trung",
}


def read_mask():
    with (ROOT / "reference/vn_grid_mask.csv").open(encoding="utf-8") as source:
        return {row["grid_id"]: row["region_name"].strip()
                for row in csv.DictReader(source) if row["in_vietnam"].lower() == "true"}


def hourly_matrix(grid_regions):
    grid_ids = list(grid_regions)
    start = np.datetime64("2023-01-01T00", "h")
    stop = np.datetime64("2026-01-01T00", "h")
    hours = int((stop - start).astype("int64"))
    values = np.full((len(grid_ids), hours), np.nan, dtype=np.float64)
    occupied = np.zeros(values.shape, dtype=bool)
    grid_lookup = pa.array(grid_ids)
    data = ds.dataset(CLEAN / "hourly_pm25_weather.parquet", format="parquet")
    for batch in data.to_batches(columns=["grid_id", "hour_utc", "pm25_ugm3"], use_threads=False):
        ids = pc.index_in(batch.column(0), value_set=grid_lookup)
        if ids.null_count:
            raise ValueError("Unknown grid in clean Parquet")
        rows = ids.to_numpy()
        columns = (batch.column(1).to_numpy().astype("datetime64[h]") - start).astype("int64")
        if ((columns < 0) | (columns >= hours)).any() or occupied[rows, columns].any():
            raise ValueError("Unexpected duplicate or out-of-range hour")
        if np.unique(rows.astype(np.int64) * hours + columns).size != columns.size:
            raise ValueError("Duplicate hour within Arrow batch")
        occupied[rows, columns] = True
        values[rows, columns] = batch.column(2).to_numpy()
    if not occupied.all():
        raise ValueError("Clean Parquet does not contain all expected grid hours")
    return values


def regional_counts(values, grid_regions):
    regions = np.array(list(grid_regions.values()))
    p95 = {name: float(np.nanquantile(values[regions == name], 0.95, method="inverted_cdf"))
           for name in sorted(set(regions))}
    cases = []
    for threshold, duration in CASES:
        by_region = dict.fromkeys(p95, 0)
        for name, series in zip(regions, values):
            changes = np.flatnonzero(np.diff((series >= threshold).astype(np.int8), prepend=0, append=0))
            count = int(np.count_nonzero(changes[1::2] - changes[::2] >= duration))
            by_region[str(name)] += count
        total = sum(by_region.values())
        north = sum(by_region[name] for name in NORTH)
        cases.append({"threshold_ugm3": threshold, "min_hours": duration, "total": total, "by_region": by_region,
                      "pct_by_region": {name: 100 * count / total for name, count in by_region.items()},
                      "north_count": north, "north_pct": 100 * north / total})
    north_cases = {(row["threshold_ugm3"], row["min_hours"]): row["grid_cell_episodes"] for row in
                   json.loads((CLEAN / "metrics/episode_sensitivity.json").read_text())}
    for row in cases:
        if row["total"] != north_cases[row["threshold_ugm3"], row["min_hours"]]:
            raise ValueError(f"Mismatch against Spark episode totals for {row}")
    return p95, cases


def spatial_events(episodes, grid_regions):
    by_coordinate = defaultdict(list)
    days = defaultdict(set)
    counts = Counter()
    label_mismatches = Counter()
    for i, record in enumerate(episodes):
        lat, lon = (round(4 * float(record[key])) for key in ("lat", "lon"))
        start, end = record["start_hour_vn"], record["end_hour_vn"]
        by_coordinate[lat, lon].append((start, end, i))
        first, last = (date.fromisoformat(value[:10]).toordinal() for value in (start, end))
        region = grid_regions[record["grid_id"]]
        counts[region] += 1
        if region != record["region_name"]:
            label_mismatches[record["region_name"], region] += 1
        days[region].update(range(first, last + 1))

    parent = list(range(len(episodes)))

    def root(i):
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    for spans in by_coordinate.values():
        spans.sort()
        if any(a[1] >= b[0] for a, b in zip(spans, spans[1:])):
            raise ValueError("Overlapping episodes within the same cell")
    for (lat, lon), spans in by_coordinate.items():
        for dlat, dlon in ((0, 1), (1, -1), (1, 0), (1, 1)):
            neighbors = by_coordinate.get((lat + dlat, lon + dlon), [])
            left = right = 0
            while left < len(spans) and right < len(neighbors):
                a_start, a_end, a_index = spans[left]
                b_start, b_end, b_index = neighbors[right]
                if max(a_start, b_start) <= min(a_end, b_end):
                    parent[root(a_index)] = root(b_index)
                if a_end <= b_end:
                    left += 1
                else:
                    right += 1
    sizes = Counter(root(i) for i in range(len(episodes)))
    top = sorted(range(len(episodes)), key=lambda i: (
        -int(episodes[i]["duration_hours"]), -float(episodes[i]["max_pm25_ugm3"]), episodes[i]["grid_id"]
    ))[:6]
    return {
        "days_by_region_vn": {name: len(items) for name, items in sorted(days.items())},
        "days_nationwide_vn": len(set().union(*days.values())),
        "connected_events": len(sizes), "largest_event_cell_episodes": max(sizes.values()),
        "top_six_same_component": len({root(i) for i in top}) == 1,
        "cell_episodes": len(episodes),
        "episode_counts_by_region": dict(sorted(counts.items())),
        "normalized_region_labels": [
            {"original_label": original, "mask_label": canonical, "episodes": count}
            for (original, canonical), count in sorted(label_mismatches.items())
        ],
    }


def main():
    regions = read_mask()
    p95, cases = regional_counts(hourly_matrix(regions), regions)
    files = sorted((CLEAN / "high_pm25_episodes_csv").glob("part-*.csv"))
    episodes = []
    for file in files:
        with file.open(encoding="utf-8") as source:
            episodes.extend(csv.DictReader(source))
    spatial = spatial_events(episodes, regions)
    report = json.loads((CLEAN / "metrics/run_report.json").read_text())
    if spatial["cell_episodes"] != report["episodes"]["episode_count"] or not spatial["top_six_same_component"]:
        raise ValueError("Episode spatial audit does not agree with the 36-month report")
    reference = next(row for row in cases if (row["threshold_ugm3"], row["min_hours"]) == (100, 12))
    if spatial["episode_counts_by_region"] != reference["by_region"]:
        raise ValueError("Recomputed reference episodes disagree with the stored episodes by region")
    result = {"p95_method": "nearest rank ceil(0.95*n), excluding nulls",
              "p95_by_region_ugm3": p95, "episode_sensitivity_by_region": cases, "spatial_reference": spatial}
    (CLEAN / "metrics/regional_episode_audit.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8",
    )


if __name__ == "__main__":
    main()
