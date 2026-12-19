#!/usr/bin/env python3
"""
Per-feed summary statistics for the archive catalog.

Reads a GTFS ZIP without extracting it and returns the service date range,
counts of agencies, routes, trips and stops, and the bounding box of stops.
Feeds that cannot be read are not an error: they get `parse_status` other
than "ok" and empty statistics, so one broken raw feed never fails a build.

It also counts trips in trips.txt that have no row in stop_times.txt. A
stop_times.txt that the publisher cut short can still be a valid CSV that
ends with a complete row and a newline, so parsing alone does not reveal it;
the trips that lost all their stop times do.
"""

import csv
import io
import time
import zipfile
from datetime import datetime
from pathlib import Path
from typing import Dict, Iterator, Optional, Set, Tuple

STAT_FIELDS = [
    "feed_format",
    "parse_status",
    "service_start",
    "service_end",
    "agency_count",
    "route_count",
    "trip_count",
    "trips_without_stop_times",
    "stop_count",
    "min_lon",
    "min_lat",
    "max_lon",
    "max_lat",
]


def _find_member(zf: zipfile.ZipFile, name: str) -> Optional[str]:
    """Return the member for a GTFS table, at top level or in one subfolder."""
    candidates = [n for n in zf.namelist() if n == name or n.endswith("/" + name)]
    if not candidates:
        return None
    return min(candidates, key=lambda n: n.count("/"))


def _rows(zf: zipfile.ZipFile, member: str) -> Iterator[Dict[str, str]]:
    with zf.open(member) as raw:
        text = io.TextIOWrapper(raw, encoding="utf-8-sig", errors="replace", newline="")
        reader = csv.DictReader(text)
        if reader.fieldnames:
            reader.fieldnames = [f.strip() for f in reader.fieldnames]
        for row in reader:
            yield row


def _count(zf: zipfile.ZipFile, name: str) -> Optional[int]:
    member = _find_member(zf, name)
    if member is None:
        return None
    return sum(1 for _ in _rows(zf, member))


def _distinct(zf: zipfile.ZipFile, member: str, column: str) -> Optional[Set[str]]:
    """Distinct stripped values of one column; None when the column is missing."""
    with zf.open(member) as raw:
        text = io.TextIOWrapper(raw, encoding="utf-8-sig", errors="replace", newline="")
        reader = csv.reader(text)
        header = [f.strip() for f in next(reader, [])]
        if column not in header:
            return None
        i = header.index(column)
        return {row[i].strip() for row in reader if len(row) > i}


def trips_without_stop_times(zf: zipfile.ZipFile) -> Optional[int]:
    """Number of distinct trip IDs in trips.txt with no row in stop_times.txt.

    None when either table or its trip_id column is missing. Frequency-based
    trips also need stop_times.txt rows, so in a complete feed this is 0.
    """
    trips_member = _find_member(zf, "trips.txt")
    times_member = _find_member(zf, "stop_times.txt")
    if trips_member is None or times_member is None:
        return None
    trips = _distinct(zf, trips_member, "trip_id")
    timed = _distinct(zf, times_member, "trip_id")
    if trips is None or timed is None:
        return None
    return len(trips - timed)


def _safe_coverage(zf: zipfile.ZipFile) -> Optional[int]:
    """trips_without_stop_times(), or None if the feed cannot be read for it."""
    try:    # a problem in stop_times.txt must not empty the other statistics
        return trips_without_stop_times(zf)
    except Exception:
        return None


def shard_coverage(shard_path: str, member: str) -> Tuple[str, Optional[int], float]:
    """Count trips without stop times of one feed stored in a shard.

    Reads the feed in place: shard members are stored uncompressed, so the
    member is a seekable ZIP. Returns (member, count or None, seconds);
    a top-level function so that a worker process can run it.
    """
    start = time.monotonic()
    try:
        with zipfile.ZipFile(shard_path) as shard, shard.open(member) as raw, zipfile.ZipFile(raw) as zf:
            value = _safe_coverage(zf)
    except Exception:
        value = None
    return member, value, round(time.monotonic() - start, 1)


def _date(value: Optional[str]) -> Optional[str]:
    """GTFS YYYYMMDD -> ISO YYYY-MM-DD; None for anything else."""
    value = (value or "").strip()
    if len(value) != 8 or not value.isdigit():
        return None
    try:
        d = datetime.strptime(value, "%Y%m%d")
    except ValueError:          # e.g. 20260231
        return None
    # Placeholders such as 99991231 or 19000101 are not service dates
    if not 1990 <= d.year <= 2100:
        return None
    return d.strftime("%Y-%m-%d")


# Feeds with at least this many located stops get a trimmed bounding box:
# the extreme TRIM share of longitudes and latitudes at each end is ignored,
# because a few misplaced stops (e.g. at 0 N or in the Pacific) would
# otherwise make the box useless for spatial search.
TRIM_MIN_STOPS = 1000
TRIM = 0.001


def bbox(lons, lats):
    """(min_lon, min_lat, max_lon, max_lat), trimmed for large feeds."""
    lons, lats = sorted(lons), sorted(lats)
    n = len(lons)
    k = int(n * TRIM) if n >= TRIM_MIN_STOPS else 0
    return tuple(round(v, 6) for v in (lons[k], lats[k], lons[n - 1 - k], lats[n - 1 - k]))


def gtfs_stats(path: Path, coverage: bool = True) -> Dict[str, object]:
    """Summarise one feed file. Never raises for bad feed content.

    With coverage=False, trips_without_stop_times is left None; the archive
    build counts it separately in worker processes (shard_coverage).
    """
    name = path.name
    stats: Dict[str, object] = {f: None for f in STAT_FIELDS}
    if name.endswith(".netex.zip"):
        stats.update(feed_format="netex", parse_status="not_parsed_netex")
        return stats
    stats["feed_format"] = "gtfs"
    try:
        with zipfile.ZipFile(path) as zf:
            if _find_member(zf, "stops.txt") is None:
                stats["parse_status"] = "missing_stops_txt"
                return stats

            # Service dates: calendar.txt ranges plus calendar_dates.txt additions
            dates = []
            member = _find_member(zf, "calendar.txt")
            if member:
                for row in _rows(zf, member):
                    for key in ("start_date", "end_date"):
                        d = _date(row.get(key))
                        if d:
                            dates.append(d)
            member = _find_member(zf, "calendar_dates.txt")
            if member:
                for row in _rows(zf, member):
                    if (row.get("exception_type") or "").strip() == "1":
                        d = _date(row.get("date"))
                        if d:
                            dates.append(d)
            if dates:
                stats["service_start"], stats["service_end"] = min(dates), max(dates)

            stats["agency_count"] = _count(zf, "agency.txt")
            stats["route_count"] = _count(zf, "routes.txt")
            stats["trip_count"] = _count(zf, "trips.txt")
            if coverage:
                stats["trips_without_stop_times"] = _safe_coverage(zf)

            n = 0
            lons, lats = [], []
            for row in _rows(zf, _find_member(zf, "stops.txt")):
                n += 1
                try:
                    lat = float(row.get("stop_lat") or "nan")
                    lon = float(row.get("stop_lon") or "nan")
                except ValueError:
                    continue
                # Skip missing, out-of-range and (0, 0) placeholder coordinates
                if -90 <= lat <= 90 and -180 <= lon <= 180 and not (lat == 0 and lon == 0):
                    lats.append(lat)
                    lons.append(lon)
            stats["stop_count"] = n
            if lats:
                stats.update(zip(("min_lon", "min_lat", "max_lon", "max_lat"), bbox(lons, lats)))
            stats["parse_status"] = "ok"
    except zipfile.BadZipFile:
        stats["parse_status"] = "bad_zip"
    except Exception as e:  # malformed CSV, encoding, truncated member, ...
        stats["parse_status"] = f"error: {type(e).__name__}"
    return stats


if __name__ == "__main__":
    import json
    import sys
    for p in sys.argv[1:]:
        print(p, json.dumps(gtfs_stats(Path(p))))
