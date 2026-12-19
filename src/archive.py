#!/usr/bin/env python3
"""
Archive module for Transitous GTFS feeds.

Downloads allowed GTFS feeds to a directory for Zenodo upload.
With the disk space cleanup hack, we have ~55GB available, so we can
download all feeds before uploading.
"""

import argparse
import os
import sys
import time
from pathlib import Path
from typing import Optional, List, Dict
from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor

import requests
from . import HTTP_HEADERS
from . import metadata
import multiprocessing
import threading
from .feedstats import gtfs_stats, shard_coverage
import zipfile
import zlib
import urllib.parse
import hashlib
import re
import shutil
import struct
from tqdm import tqdm

from .audit import get_allowed_feeds, LICENSE_JSON_URL
from .discovery import (
    fetch_directory_index,
    parse_directory_listing,
    enrich_file_metadata,
    list_subdirectory_files,
    DIRECTORY_URL,
)


# Configuration
DEFAULT_OUTPUT_DIR = Path("./output/feeds")

# Weekly snapshots of the Transitous GTFS folder kept by a Transitous maintainer
# (https://github.com/public-transport/transitous/issues/1617).
MIRROR_BASE_URL = "https://mirror.traines.eu/transitous-gtfs/"
# Unprocessed feeds as Transitous downloaded them (nginx: /source-data/raw/ ->
# downloads/; /gtfs/ and /source-data/processed/ both serve out/). This folder
# has no license.json, config.yml or scripts/; those come from DIRECTORY_URL.
RAW_DIRECTORY_URL = "https://api.transitous.org/source-data/raw/"
# The mirror's _README.txt: "starting 2026-10-07, archive of
# https://api.transitous.org/source-data/raw/ (unprocessed feeds), before,
# archive of https://api.transitous.org/source-data/processed/ (feeds
# processed by gtfsclean)".
MIRROR_RAW_SINCE = "2026-10-07"

SOFTWARE_NOTE = (
    "These commits are the newest commits in each repository on the capture date. "
    "They show the latest software state that Transitous could have used. "
    "Transitous does not publish which build processed each feed. "
    "Transitous runs gtfsclean on a feed only when a new upstream download arrives. "
    "The Transitous import container installs the newest gtfsclean commit at image build time. "
    "Transitous therefore fetched each feed between its source_last_modified time and the capture date. "
    "For processed feeds, an earlier commit of Transitous or gtfsclean may have cleaned the feed."
)


def software_state(until: str, variant: str) -> Dict:
    """Newest commit of Transitous (and of gtfsclean for processed feeds) at `until`.

    Never fails the build: a lookup error is recorded instead of a commit.
    """
    repos = [("transitous", "public-transport/transitous")]
    if variant == "processed":
        repos.append(("gtfsclean", "public-transport/gtfsclean"))
    headers = {"Accept": "application/vnd.github+json", **HTTP_HEADERS}
    if os.environ.get("GITHUB_TOKEN"):
        headers["Authorization"] = f"Bearer {os.environ['GITHUB_TOKEN']}"
    out = {"captured_before": until, "note": SOFTWARE_NOTE}
    for name, repo in repos:
        entry = {"repository": f"https://github.com/{repo}"}
        for attempt in range(3):   # a transient error would otherwise be frozen into the version
            try:
                r = requests.get(f"https://api.github.com/repos/{repo}/commits",
                                 params={"until": until, "per_page": 1}, headers=headers, timeout=30)
                r.raise_for_status()
                c = r.json()[0]
                entry.update(commit=c["sha"], date=c["commit"]["committer"]["date"])
                entry.pop("error", None)
                break
            except (requests.RequestException, ValueError, LookupError) as e:
                entry.update(commit=None, error=str(e)[:200])
                if attempt < 2:
                    time.sleep(10 * (attempt + 1))
        out[name] = entry
    return out


MDB_CATALOG_URL = "https://files.mobilitydatabase.org/feeds_v2.csv"
_GTFS_SPECS = ("gtfs", "netex")


def _github_headers() -> Dict[str, str]:
    headers = dict(HTTP_HEADERS)
    if os.environ.get("GITHUB_TOKEN"):
        headers["Authorization"] = f"Bearer {os.environ['GITHUB_TOKEN']}"
    return headers


def _get(url: str, headers: Optional[Dict] = None, timeout: int = 120, tries: int = 3,
         params: Optional[Dict] = None) -> requests.Response:
    """GET with retries; raises the last error."""
    for attempt in range(tries):
        try:
            r = requests.get(url, headers=headers or HTTP_HEADERS, timeout=timeout, params=params)
            r.raise_for_status()
            return r
        except requests.RequestException:
            if attempt == tries - 1:
                raise
            time.sleep(10 * (attempt + 1))
    raise RuntimeError("unreachable")


ATLAS_REPO = "transitland/transitland-atlas"
_REGISTRY_TYPES = {"mobility-database": "mdb", "transitland-atlas": "transitland"}


def registry_kinds(captured: str, mdb_ids: set, atlas_ids: set) -> Dict:
    """What each referenced registry ID produces, resolved as Transitous does it.

    Transitland (src/transitland.py): an Atlas entry gives a timetable file only if its urls have
    static_current or static_historic. Transitous CI checks out the Atlas submodule with --remote,
    so the Atlas revision is the newest main commit before `captured`.
    Mobility Database (src/mobilitydatabase.py): data_type gtfs gives a timetable file; gtfs_rt
    and gbfs give none. Records of any other shape stay unknown. Only the current catalogue CSV exists; a feed ID keeps its data type.
    Returns {"mdb": {id: "static"|"none"}, "transitland": {...}, "mdb_ok", "transitland_ok",
    "atlas_commit", "mdb_catalog_sha256", "errors"}. Only referenced IDs are kept, so the result
    can be stored with the version and the classification replayed. IDs missing from a registry
    that was read are absent; the caller treats them, and every ID of an unreadable registry, as
    unknown.
    """
    import csv
    import io
    import json
    import tarfile
    out: Dict = {"mdb": {}, "transitland": {}, "mdb_ok": False, "transitland_ok": False, "errors": []}
    if atlas_ids:
        try:
            c = _get(f"https://api.github.com/repos/{ATLAS_REPO}/commits",
                     headers={"Accept": "application/vnd.github+json", **_github_headers()}, timeout=30,
                     params={"until": captured, "per_page": 1}).json()
            out["atlas_commit"] = c[0]["sha"]
            r = _get(f"https://codeload.github.com/{ATLAS_REPO}/tar.gz/{c[0]['sha']}", headers=_github_headers())
            read = 0
            with tarfile.open(fileobj=io.BytesIO(r.content), mode="r:gz") as tar:
                for member in tar:
                    parts = member.name.split("/")    # <root>/feeds/x.dmfr.json, as src/transitland.py reads
                    if member.isfile() and len(parts) == 3 and parts[1] == "feeds" and parts[2].endswith(".dmfr.json"):
                        try:
                            data = json.load(tar.extractfile(member))
                        except ValueError:
                            continue
                        feeds = data.get("feeds") if isinstance(data, dict) else None
                        if not isinstance(feeds, list):
                            continue
                        read += 1
                        for feed in feeds:
                            if isinstance(feed, dict) and feed.get("id") in atlas_ids:
                                urls = feed.get("urls")
                                if not isinstance(urls, dict):
                                    continue   # Transitous cannot resolve it either: unknown, kept
                                static = "static_current" in urls or "static_historic" in urls
                                out["transitland"][feed["id"]] = "static" if static else "none"
            if not read:   # a restructured Atlas would otherwise make every ID unknown without notice
                raise ValueError(f"no readable feeds/*.dmfr.json at {c[0]['sha']}")
            out["transitland_ok"] = True
        except (requests.RequestException, OSError, EOFError, zlib.error, ValueError, TypeError, KeyError,
                IndexError, tarfile.TarError) as e:
            out["errors"].append(f"transitland-atlas: {str(e)[:150]}")
    if mdb_ids:
        try:
            r = _get(MDB_CATALOG_URL, timeout=60)
            out["mdb_catalog_sha256"] = hashlib.sha256(r.content).hexdigest()
            rows = 0
            reader = csv.DictReader(io.StringIO(r.content.decode("utf-8")))
            if not {"id", "data_type"} <= set(reader.fieldnames or []):
                raise ValueError("feeds_v2.csv has no id or data_type column")
            for row in reader:
                rows += 1
                kind = {"gtfs": "static", "gtfs_rt": "none", "gbfs": "none"}.get(row.get("data_type") or "")
                if row["id"] in mdb_ids and kind:   # other or empty data types stay unknown
                    out["mdb"][row["id"]] = kind
            if not rows:
                raise ValueError("feeds_v2.csv has no rows")
            out["mdb_ok"] = True
        except (requests.RequestException, ValueError, KeyError, UnicodeDecodeError, csv.Error) as e:
            out["errors"].append(f"mobility-database: {str(e)[:150]}")
    return out


def source_kind(source: Dict, kinds: Dict) -> str:
    """'static' if the source gives Transitous a timetable file (or makes MOTIS import one),
    'none' if it gives none (realtime, bike share), 'unknown' if the registry evidence is missing."""
    kind = source.get("type")
    if kind == "url":
        # src/fetch.py never downloads url sources, but src/generate-motis-config.py imports an
        # existing <region>_<name>.<spec>.zip for an active url source whose spec (default gtfs)
        # is gtfs or netex, and generate-attribution.py does not list it
        return "static" if source.get("spec", "gtfs") in _GTFS_SPECS else "none"
    registry = _REGISTRY_TYPES.get(kind)
    if registry:
        rid = str((source.get("mdb-id") if registry == "mdb" else source.get("transitland-atlas-id")) or "")
        if not kinds.get(f"{registry}_ok"):
            return "unknown"
        return kinds.get(registry, {}).get(rid, "unknown")
    return "static" if source.get("spec", "gtfs") in _GTFS_SPECS else "none"


def _file_status(entries: List[tuple]) -> Optional[Dict[str, str]]:
    """Status of one file name from its (source, kind) entries; None if it produces no file."""
    static = [s for s, k in entries if k == "static"]
    unknown = [s for s, k in entries if k == "unknown"]
    active = [s for s in static if not s.get("skip")]
    if not static and not unknown:
        return None
    if active:
        chosen, status = active[0], "active"
    elif unknown:
        chosen, status = unknown[0], ""       # cannot tell: the file is kept
    else:
        chosen, status = static[0], "skipped"
    return {
        "transitous_status": status,
        "skip_reason": " ".join(str(chosen.get("skip-reason") or "").split()) if status == "skipped" else "",
        "source_type": str(chosen.get("type") or ""),
        "registry_id": str(chosen.get("mdb-id") or chosen.get("transitland-atlas-id") or ""),
    }


def mirror_capture_time(base_url: str) -> Optional[str]:
    """Time (UTC, ISO) when a dated mirror directory was written, from its parent's nginx listing.

    For https://mirror.example/x/2026-11-30/ the parent listing has a row
    '2026-11-30/  30-Nov-2026 20:29'. Returns None if the row is missing or shows a later day
    (the folder was edited after the capture). Raises if the listing cannot be read, so a
    transient error cannot silently pick a later Transitous commit.
    """
    m = re.match(r"^(.*/)(\d{4}-\d{2}-\d{2})/$", base_url)
    if not m:
        return None
    for attempt in range(3):
        try:
            html = fetch_directory_index(m.group(1))
            break
        except requests.RequestException:
            if attempt == 2:
                raise
            time.sleep(10 * (attempt + 1))
    row = re.search(r'href="' + re.escape(m.group(2)) + r'/"[^>]*>[^<]*</a>\s+(\d{2}-\w{3}-\d{4} \d{2}:\d{2})', html)
    iso = metadata.iso_listing_time(row.group(1)) if row else ""
    # The folder time changes whenever an entry changes; a later day means a later edit
    # (2026-01-19 shows 21-Jan-2026), not the capture, so it is not used then
    return iso if iso[:10] == m.group(2) else None


def _read_feed_regions(commit: Optional[str], repo: str, out: Dict) -> Optional[Dict[str, Optional[List[Dict]]]]:
    """feeds/*.json at `commit` as {region: sources, or None if the file does not parse or has
    the wrong shape}. On failure, sets out["error"] and returns None."""
    import io
    import json
    import tarfile
    if not commit:
        out["error"] = "no Transitous commit for the time"
        return None
    try:
        r = _get(f"https://codeload.github.com/{repo}/tar.gz/{commit}", headers=_github_headers())
        regions: Dict[str, Optional[List[Dict]]] = {}
        with tarfile.open(fileobj=io.BytesIO(r.content), mode="r:gz") as tar:
            for member in tar:
                parts = member.name.split("/")
                if not (member.isfile() and len(parts) == 3 and parts[1] == "feeds"
                        and parts[2].endswith(".json")):
                    continue
                region = parts[2][:-len(".json")]
                try:
                    data = json.load(tar.extractfile(member))
                except ValueError:
                    data = None
                sources = data.get("sources") if isinstance(data, dict) else None
                ok = isinstance(sources, list) and all(isinstance(s, dict) and s.get("name") for s in sources)
                regions[region] = sources if ok else None
    except (requests.RequestException, OSError, EOFError, zlib.error, tarfile.TarError) as e:
        out["error"] = f"{type(e).__name__}: {str(e)[:200]}"
        return None
    if not any(v for v in regions.values()):
        out["error"] = f"no readable feeds/*.json in {repo}@{commit}"
        return None
    return regions


def _entries_by_file(regions: Dict[str, Optional[List[Dict]]]) -> Dict[str, List[Dict]]:
    """Feed-list entries keyed by the file name Transitous gives them, <region>_<name>.<spec>.zip."""
    out: Dict[str, List[Dict]] = {}
    for region, sources in regions.items():
        for source in sources or []:
            out.setdefault(f"{region}_{source['name']}.{source.get('spec', 'gtfs')}.zip", []).append(source)
    return out


# A file is left out only if its feed-list entries were the same this long before the capture.
# This covers the 48 h licence allowance, the daily router update (the routers can serve the
# previous day's import) and the import itself, with margin.
FEED_LIST_WINDOW = timedelta(days=7)


def latest_commit(repo: str, until: str) -> Optional[str]:
    """SHA of the newest commit on the default branch at or before `until` (ISO time)."""
    try:
        c = _get(f"https://api.github.com/repos/{repo}/commits", timeout=30,
                 headers={"Accept": "application/vnd.github+json", **_github_headers()},
                 params={"until": until, "per_page": 1}).json()
        return c[0]["sha"]
    except (requests.RequestException, ValueError, LookupError, TypeError):
        return None


def feed_entries_before(captured: str, repo: str = "public-transport/transitous") -> Dict:
    """Feed-list entries at the newest commit FEED_LIST_WINDOW before `captured`:
    {"time", "commit", "entries", "broken_regions"} or {"time", "commit", "error"}."""
    when = (_utc(captured) - FEED_LIST_WINDOW).strftime("%Y-%m-%dT%H:%M:%SZ")
    out: Dict = {"time": when, "commit": latest_commit(repo, when)}
    regions = _read_feed_regions(out["commit"], repo, out)
    if regions is not None:
        out["entries"] = _entries_by_file(regions)
        out["broken_regions"] = sorted(r for r, v in regions.items() if v is None)
    return out


def _use_state(entries: List[Dict], kinds: Dict) -> str:
    """'absent' (no entry gives the file name), 'unused' (every entry is skipped or gives no
    timetable file), or 'used' (an entry may give the file: active, or of unknown kind)."""
    if not entries:
        return "absent"
    return "used" if any(not e.get("skip") and source_kind(e, kinds) != "none" for e in entries) else "unused"


def mark_unchanged(feeds: List[Dict], now: Dict, before: Dict) -> None:
    """Set feed["unchanged_in_window"]: True if the file was unused in the same way (absent from the
    feed list, or present with every entry skipped or without a timetable) at the capture commit
    and at the commit FEED_LIST_WINDOW earlier. A source skipped, removed or added only recently
    may still be in the import that the routers serve, so its file is kept. Edits that do not
    change this, such as a new skip reason or URL, do not count. Registry kinds are those at the
    capture time for both commits."""
    kinds = now.get("registry") or {}
    broken = set(now.get("broken_regions") or []) | set(before.get("broken_regions") or [])
    for feed in feeds:
        name = feed.get("archive_filename") or feed.get("filename", "")
        if not ("entries" in now and "entries" in before) or name.split("_", 1)[0] in broken:
            feed["unchanged_in_window"] = False
            continue
        state = _use_state(now["entries"].get(name, []), kinds)
        feed["unchanged_in_window"] = state != "used" and state == _use_state(before["entries"].get(name, []), kinds)


def transitous_feed_status(commit: Optional[str], captured: Optional[str] = None,
                           repo: str = "public-transport/transitous", kinds: Optional[Dict] = None) -> Dict:
    """Status of every Transitous timetable source at `commit`, keyed by the file name it produces.

    Reads feeds/*.json from the commit's source archive. Transitous names each file
    <region>_<source name>.<spec>.zip with the spec written in feeds/*.json (default gtfs), before
    it resolves registry sources (src/fetch.py). Returns {"commit", "files", "broken_regions",
    "registry"} or {"commit", "error"}. A region file that does not parse or has the wrong shape
    is listed in "broken_regions"; its files get no status, so they are never left out.
    """
    out: Dict = {"commit": commit}
    regions = _read_feed_regions(commit, repo, out)
    if regions is None:
        return out
    if kinds is None:
        ids = [s for v in regions.values() if v for s in v]
        kinds = registry_kinds(captured or "", {str(s.get("mdb-id")) for s in ids if s.get("type") == "mobility-database"},
                               {str(s.get("transitland-atlas-id")) for s in ids if s.get("type") == "transitland-atlas"})
    raw = _entries_by_file(regions)
    entries = {name: [(s, source_kind(s, kinds)) for s in sources] for name, sources in raw.items()}
    files = {}
    for name, items in entries.items():
        status = _file_status(items)
        if status is not None:
            files[name] = status
    out["files"] = files
    out["entries"] = raw
    out["broken_regions"] = sorted(r for r, v in regions.items() if v is None)
    # Everything needed to replay the classification: registry revisions and the kinds of the
    # referenced IDs (small: only IDs that Transitous uses)
    out["registry"] = kinds
    return out


def _utc(value: str) -> datetime:
    """ISO time ('...Z' or with offset) as an aware UTC datetime."""
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def _http_time(value: str) -> str:
    """HTTP date (RFC 7231; a date without a zone is taken as UTC) as UTC ISO."""
    import email.utils
    dt = email.utils.parsedate_to_datetime(value)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def license_list_time(license_origin: Optional[str], response_last_modified: Optional[str],
                      is_copy: bool = False) -> Optional[str]:
    """When the licence list was written (UTC ISO), or None if unknown.

    For a copy (--license-origin names another file), only the "(Last-Modified ...)" note of the
    origin counts: the copy's own server time says when the copy was made. Otherwise the
    Last-Modified header of the response that returned the bytes. The directory listing is not
    used: it may describe another copy of the file. A note that does not parse gives None.
    """
    m = re.search(r"Last-Modified:?\s+([^)]+)\)", license_origin or "")
    value = m.group(1) if m else (None if is_copy else response_last_modified)
    if not value:
        return None
    try:
        return _http_time(value.strip())
    except (TypeError, ValueError, IndexError):
        return None


# A licence list older than this (relative to the capture time) may miss files that Transitous
# added and dropped in between; Transitous rewrites license.json about once a day
MAX_LICENSE_AGE = timedelta(hours=48)


def motis_config_paths(config_url: str) -> Dict:
    """Timetable files that the Transitous MOTIS configuration at `config_url` imports:
    {"source", "paths"} if it was read, {"source", "error"} if not (HTTP 404 means the source
    has none, as on raw mirror snapshots)."""
    import yaml
    out: Dict = {"source": config_url}
    try:
        r = requests.get(config_url, timeout=60, headers=HTTP_HEADERS)
        if r.status_code == 404:
            out["error"] = "no config.yml in the source"
            return out
        r.raise_for_status()
        datasets = (yaml.safe_load(r.content) or {}).get("timetable", {}).get("datasets") or {}
        out["paths"] = sorted({d["path"] for d in datasets.values() if isinstance(d, dict) and d.get("path")})
    except (requests.RequestException, yaml.YAMLError, AttributeError, TypeError) as e:
        out["error"] = f"{type(e).__name__}: {str(e)[:150]}"
    return out


def split_unused(feeds: List[Dict]) -> tuple:
    """(kept, left_out): a file is left out only when the Transitous records agree that it was
    not used: its source is skipped or gone from the feed list, and has been for FEED_LIST_WINDOW
    (mark_unchanged), and license.json does not list it. A file that the MOTIS configuration of the
    source names (in_motis_config) and files with unknown status are always kept."""
    def unused(f: Dict) -> bool:
        return (f.get("transitous_status") in ("skipped", "not_in_feed_list") and not f.get("in_license_list")
                and f.get("unchanged_in_window") is True and not f.get("in_motis_config"))
    return [f for f in feeds if not unused(f)], [f for f in feeds if unused(f)]


def apply_feed_status(feeds: List[Dict], status: Dict) -> None:
    """Set the feed-list columns on each feed; all empty when the feed list is unknown."""
    files = status.get("files")
    for feed in feeds:
        name = feed.get("archive_filename") or feed.get("filename", "")
        entry = (files or {}).get(name) or {}
        known = files is not None and name.split("_", 1)[0] not in status.get("broken_regions", [])
        feed["transitous_status"] = entry.get("transitous_status", "not_in_feed_list" if known else "")
        for key in ("skip_reason", "source_type", "registry_id"):
            feed[key] = entry.get(key, "")


VARIANT_DESCRIPTIONS = {
    "processed": (
        "This snapshot contains processed feeds prepared by Transitous "
        "(https://github.com/public-transport/transitous). "
        "Transitous cleans most GTFS feeds with gtfsclean "
        "(https://github.com/public-transport/gtfsclean), a fork of gtfstidy. "
        "By default, Transitous runs gtfsclean to fix ZIP structure, check for (0, 0) coordinates, "
        "and drop trips with unrealistic speeds. "
        "Per-feed Transitous settings can also drop invalid entries, remove shapes, or remove agencies "
        "that another feed covers. "
        "NeTEx feeds and feeds with use-gtfsclean set to false skip gtfsclean. "
        "Transitous uses these feeds for routing with MOTIS (https://github.com/motis-project/motis) "
        "at https://api.transitous.org. MOTIS does not change the feed files; during the import it applies "
        "the config.yml settings and Lua scripts to its own copy of the data."
    ),
    "raw": (
        "This snapshot contains unprocessed source feeds as Transitous "
        "(https://github.com/public-transport/transitous) downloaded them from upstream publishers. "
        "Transitous saved these files before running gtfsclean "
        "(https://github.com/public-transport/gtfsclean) or per-feed CSV quote fixes."
    ),
}
MAX_RETRIES = 3
RETRY_DELAY = 5  # seconds
CHUNK_SIZE = 8192  # 8KB chunks for streaming

def get_shard_name(country_code: str) -> str:
    """One shard per first letter of the country code: feeds_a.zip ... feeds_z.zip.

    Stable across versions (feeds_g.zip always holds GB) and small enough
    (largest about 2.8 GB in November 2026) for one upload per shard; at most
    26 shards plus about 13 other files, under Zenodo's 100 files per record.
    """
    if not country_code or country_code.lower() == "misc":
        return "feeds_misc.zip"
    char = country_code[0].lower()
    return f"feeds_{char}.zip" if "a" <= char <= "z" else "feeds_misc.zip"


def shard_of(feed: Dict) -> str:
    """Shard file of a feed, from its country code (feeds_misc.zip if it has none)."""
    iso = feed.get('country_code', 'misc')
    return get_shard_name(iso.split('-')[0] if iso else 'misc')


def parse_http_date(date_str: str) -> Optional[tuple[int, int, int, int, int, int]]:
    """Parse HTTP date string (e.g. '30-Dec-2025 19:56') into a time tuple for zipfile."""
    if not date_str:
        return None
    try:
        dt = datetime.strptime(date_str, "%d-%b-%Y %H:%M")
        if dt.year < 1980:          # ZIP timestamps start in 1980
            return None
        return (dt.year, dt.month, dt.day, dt.hour, dt.minute, dt.second)
    except ValueError:
        return None


def download_file(url: str, dest_path: Path, retries: int = 8, progress: bool = False,
                  info: Optional[Dict] = None) -> Optional[str]:
    """
    Download a file, resuming with HTTP Range requests after a broken
    connection, and return its SHA-256 (None if it never completes).

    Very large feeds (e.g. the 2 GB British feed) can lose the connection
    mid-transfer; restarting from zero would fail the same way each time.
    The hash is computed over the finished file.

    A resume sends If-Range with the validator (strong ETag, else
    Last-Modified) of the first response, so a file that changed on the
    server between attempts is downloaded again from the start (HTTP 200)
    instead of joining an old start to a new end.

    If `info` is a dict, it receives the Last-Modified header of the full (HTTP 200)
    response that the stored bytes start with, as info["last_modified"].
    """
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    if dest_path.exists():
        dest_path.unlink()
    total = None
    validator = None
    for attempt in range(retries):
        have = dest_path.stat().st_size if dest_path.exists() else 0
        headers = dict(HTTP_HEADERS)
        if have and validator:
            headers["Range"] = f"bytes={have}-"
            headers["If-Range"] = validator
        elif have:                             # nothing to check a resume against
            dest_path.unlink()
            have = 0
        try:
            with requests.get(url, stream=True, timeout=60, headers=headers) as response:
                if response.status_code == 416:
                    dest_path.unlink(missing_ok=True)   # file shrank or changed: start over
                    total = validator = None
                    raise requests.RequestException("HTTP 416 on resume")
                response.raise_for_status()
                if response.status_code == 206:
                    unit, _, spec = response.headers.get("content-range", "").partition(" ")
                    span, _, size_text = spec.partition("/")
                    first = span.split("-", 1)[0]
                    if unit != "bytes" or not first.isdigit() or int(first) != have or not size_text.isdigit() \
                            or (total is not None and int(size_text) != total):
                        dest_path.unlink(missing_ok=True)
                        total = validator = None
                        raise requests.RequestException(f"unexpected Content-Range {spec!r}")
                    total = int(size_text)
                else:
                    have = 0                   # full response: changed file or Range ignored
                    total = int(response.headers.get("content-length", 0)) or None
                    etag = response.headers.get("etag", "")
                    validator = (etag if etag and not etag.startswith("W/")
                                 else response.headers.get("last-modified"))
                    if info is not None:
                        info["last_modified"] = response.headers.get("last-modified")
                with open(dest_path, "ab" if have else "wb") as f:
                    for chunk in response.iter_content(chunk_size=1 << 16):
                        if chunk:
                            f.write(chunk)
            size = dest_path.stat().st_size
            if total is None or size == total:
                break
            raise requests.RequestException(f"incomplete: {size} of {total} bytes")
        except requests.RequestException as e:
            print(f"  ⚠ {dest_path.name}: attempt {attempt + 1}/{retries} failed ({e}); resuming")
            time.sleep(min(RETRY_DELAY * (attempt + 1), 60))
    else:
        return None
    if total is not None and dest_path.stat().st_size != total:
        return None
    h = hashlib.sha256()
    with open(dest_path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def generate_license_md(path: Path, feeds: list, provenance: Optional[Dict] = None):
    """
    Generate a visual license snapshot file (LICENSE.md).

    Args:
        path: Path to save the LICENSE.md
        feeds: List of feed dictionaries (from license.json)
        provenance: Snapshot date, source, variant and licence-list source
    """
    provenance = provenance or {}
    # Files without a license.json entry carry no attribution; they are
    # listed separately instead of under "Unknown Country".
    unlisted = sorted(f.get('filename') or '' for f in feeds if f.get('in_license_list') is False)
    feeds = [f for f in feeds if f.get('in_license_list') is not False]
    # Load template
    from jinja2 import Environment, FileSystemLoader
    
    template_dir = Path(__file__).parent.parent / "templates"
    env = Environment(loader=FileSystemLoader(template_dir))
    template = env.get_template("LICENSE.md.jinja2")
    
    # 1. Group feeds by Country -> Subdivision -> Feed Name
    countries = {} 
    
    for feed in feeds:
        c_name = feed.get('country_name') or "Unknown Country"
        s_name = feed.get('subdivision_name') or "" 
        f_name = feed.get('human_name') or feed.get('name') or "Unknown Feed"
        
        if c_name not in countries:
            countries[c_name] = {}
        if s_name not in countries[c_name]:
            countries[c_name][s_name] = {}
        if f_name not in countries[c_name][s_name]:
            countries[c_name][s_name][f_name] = []
            
        # Parse host for display
        feed['source_redacted'] = metadata.redact_url(feed.get('source') or '')
        if 'source' in feed and feed['source']:
            try:
                feed['source_host'] = urllib.parse.urlparse(feed['source']).hostname
            except:
                feed['source_host'] = "unknown-host"
        else:
            feed['source_host'] = "unknown"
            
        countries[c_name][s_name][f_name].append(feed)
        
    # 2. Sort keys to create structured list for Jinja2
    sorted_countries = []
    
    # Sort countries alphabetically
    for c_name in sorted(countries.keys()):
        all_subs = countries[c_name]
        sorted_subs = []
        
        # Sort subdivisions alphabetically
        for s_name in sorted(all_subs.keys()):
            all_feed_names = all_subs[s_name]
            sorted_feed_groups = []
            
            # Sort feed names alphabetically
            for f_name in sorted(all_feed_names.keys()):
                feeds_list = all_feed_names[f_name]
                # No internal sorting needed if they are identical sources, 
                # but maybe sort by separate filename to be deterministic
                feeds_list.sort(key=lambda f: f.get('filename') or "")
                
                sorted_feed_groups.append({
                    'name': f_name,
                    'feeds': feeds_list
                })
            
            sorted_subs.append({
                'name': s_name,
                'feed_groups': sorted_feed_groups
            })
            
        sorted_countries.append({
            'name': c_name,
            'subdivisions': sorted_subs
        })
            
    content = template.render(countries=sorted_countries, p=provenance, unlisted=unlisted)

    with open(path, "w") as f:
        f.write(content)




def read_bytes(source: str, info: Optional[Dict] = None) -> bytes:
    """Read a local path or an http(s) URL; `info` receives the URL's Last-Modified header."""
    if source.startswith(("http://", "https://")):
        response = requests.get(source, timeout=120, headers=HTTP_HEADERS)
        response.raise_for_status()
        if info is not None:
            info["last_modified"] = response.headers.get("Last-Modified")
        return response.content
    return Path(source).read_bytes()


def archive_transitous_config(base_url: str, output_dir: Path, verbose: bool = True) -> None:
    """
    Save Transitous' config.yml and bundle its scripts/*.lua into
    transitous_scripts.zip, if the source directory has them.
    """
    response = requests.get(f"{base_url}config.yml", timeout=60, headers=HTTP_HEADERS)
    if response.status_code >= 500:
        response.raise_for_status()     # a server error is not "absent"
    if response.status_code == 200:
        (output_dir / "config.yml").write_bytes(response.content)
        if verbose:
            print("✓ Saved config.yml")
    elif verbose:
        print(f"ℹ No config.yml in source (HTTP {response.status_code})")

    response = requests.get(f"{base_url}scripts/", timeout=60, headers=HTTP_HEADERS)
    if response.status_code >= 500:
        response.raise_for_status()
    if response.status_code != 200:
        if verbose:
            print(f"ℹ No scripts/ folder in source (HTTP {response.status_code})")
        return
    names = list_subdirectory_files(response.text, ".lua")
    if not names:
        return
    with zipfile.ZipFile(output_dir / "transitous_scripts.zip", "w", zipfile.ZIP_DEFLATED) as zf:
        for name in names:
            r = requests.get(f"{base_url}scripts/{urllib.parse.quote(name)}", timeout=60, headers=HTTP_HEADERS)
            r.raise_for_status()
            # Fixed timestamp keeps the ZIP reproducible
            zf.writestr(zipfile.ZipInfo(f"scripts/{name}"), r.content, compress_type=zipfile.ZIP_DEFLATED)
    if verbose:
        print(f"✓ Bundled {len(names)} Lua scripts into transitous_scripts.zip")


def locate_members(shard_path: Path, metas: Dict[str, Dict]) -> None:
    """
    Record each member's data offset and length from the written shard and
    check that those bytes hash to the feed's SHA-256.

    The offset is read from the member's local header (name and extra-field
    lengths), not computed, because ZIP64 members carry an extra field.
    """
    with zipfile.ZipFile(shard_path) as zf, open(shard_path, 'rb') as raw:
        for info in zf.infolist():
            raw.seek(info.header_offset)
            header = raw.read(30)
            if header[:4] != b'PK\x03\x04':
                raise ValueError(f"{shard_path.name}: bad local header for {info.filename}")
            name_len, extra_len = struct.unpack('<HH', header[26:30])
            offset = info.header_offset + 30 + name_len + extra_len
            if info.compress_type != zipfile.ZIP_STORED or info.compress_size != info.file_size:
                raise ValueError(f"{shard_path.name}: {info.filename} is not stored uncompressed")
            raw.seek(offset)
            h = hashlib.sha256()
            left = info.file_size
            while left:
                block = raw.read(min(left, 1 << 20))
                h.update(block)
                left -= len(block)
            meta = metas[info.filename]
            if h.hexdigest() != meta['checksum']:
                raise ValueError(f"{shard_path.name}: byte range of {info.filename} does not match its SHA-256")
            meta['offset'], meta['length'] = offset, info.file_size



def _lower_priority() -> None:
    try:
        os.nice(19)
    except (AttributeError, OSError):   # not available on every platform
        pass


class CoverageCounter:
    """Counts trips without stop times in worker processes while the build goes on.

    Each finished shard's GTFS feeds are queued as soon as the shard is written,
    so the counting overlaps the download of the remaining shards. collect()
    waits at most `wait_minutes` after the last shard, then stops the workers:
    a feed whose count is unfinished keeps an empty value, so the counting can
    add at most that long to the build. workers=0 disables the count.
    """

    def __init__(self, workers: int = 2, wait_minutes: float = 5.0):
        self.workers, self.wait_minutes = workers, wait_minutes
        # Lowest CPU priority: downloads, hashing and bundling in the main process come first
        self.pool = (multiprocessing.get_context("spawn").Pool(workers, initializer=_lower_priority)
                     if workers > 0 else None)
        self.pending = []

    def stop(self, grace_seconds: float = 5.0) -> None:
        """Stop the workers without ever blocking the build.

        Pool.terminate() can block forever: a worker killed while it waits for
        work (for example by the kernel's out-of-memory killer) dies holding the
        task-queue lock that terminate() then waits for. So terminate() runs in a
        daemon thread; if it has not returned after `grace_seconds`, the worker
        processes are killed and the build goes on. Safe to call more than once.
        """
        pool, self.pool = self.pool, None
        if pool is None:
            return
        workers = list(getattr(pool, "_pool", []))   # the worker processes, before terminate() clears them
        stopper = threading.Thread(target=pool.terminate, daemon=True)
        stopper.start()
        stopper.join(grace_seconds)
        if stopper.is_alive():
            for proc in workers:
                if proc.exitcode is None:
                    proc.kill()
            print(f"⚠ coverage workers did not stop within {grace_seconds} s; killed them", flush=True)
            return
        pool.join()

    def submit(self, shard_path: Path, member: str) -> None:
        if self.pool is not None:
            self.pending.append((member, self.pool.apply_async(shard_coverage, (str(shard_path), member))))

    def collect(self, verbose: bool = True) -> tuple[Dict[str, Optional[int]], Dict]:
        """Results by archive_filename, and a summary for the provenance record."""
        # counted: a number; not_countable: the count finished but the feed has no readable trips.txt and
        # stop_times.txt with a trip_id column; not_counted: the count did not finish within the wait limit
        summary = {"workers": self.workers, "wait_limit_minutes": self.wait_minutes,
                   "feeds": len(self.pending), "counted": 0, "not_countable": 0, "not_counted": 0,
                   "wait_seconds": 0.0}
        values: Dict[str, Optional[int]] = {}
        if self.pool is None:
            summary["not_counted"] = len(self.pending)
            return values, summary
        self.pool.close()
        start = time.monotonic()
        deadline = start + self.wait_minutes * 60
        slowest = []
        for member, result in self.pending:
            try:
                _, value, seconds = result.get(timeout=max(0.0, deadline - time.monotonic()))
                slowest.append((seconds, member))
                outcome = "counted" if value is not None else "not_countable"
            except multiprocessing.TimeoutError:
                value, outcome = None, "not_counted"
            values[member] = value
            summary[outcome] += 1
            if outcome != "counted":
                summary.setdefault(f"{outcome}_feeds", []).append(member)
        summary["wait_seconds"] = round(time.monotonic() - start, 1)
        self.stop()
        if verbose:
            print(f"Trips without stop times: {summary['counted']} of {summary['feeds']} feeds counted, "
                  f"waited {summary['wait_seconds']} s after the last shard (limit {self.wait_minutes} min)")
            if summary.get("not_counted_feeds"):
                print("  ⚠ not counted within the limit (empty in catalog.csv): "
                      + ", ".join(summary["not_counted_feeds"]))
            if summary.get("not_countable_feeds"):
                print(f"  not countable (no readable trips.txt/stop_times.txt with trip_id): "
                      f"{summary['not_countable']} feeds")
            for seconds, member in sorted(slowest, reverse=True)[:5]:
                print(f"  slowest count: {member} {seconds} s")
            flagged = sorted(((v, m) for m, v in values.items() if v), reverse=True)[:10]
            for v, m in flagged:
                print(f"  ⚠ {m}: {v} trips without stop times")
        return values, summary


def process_shard(
    shard_filename: str, 
    shard_feeds: List[Dict], 
    output_dir: Path, 
    verbose: bool = True,
    counter: Optional[CoverageCounter] = None,
) -> List[Dict]:
    """
    Process a single shard: download feeds, bundle into zip, and cleanup.
    
    Returns:
        List of metadata for successfully downloaded feeds in this shard.
    """
    if verbose:
        print(f"\n📦 Processing shard: {shard_filename} ({len(shard_feeds)} feeds)")
    
    shard_path = output_dir / shard_filename
    temp_dir = output_dir / f"temp_{shard_filename.replace('.zip', '').replace('_', '-')}"
    temp_dir.mkdir(parents=True, exist_ok=True)
    
    downloaded_metadata = []
    current_shard_files = []

    for feed in shard_feeds:
        feed_name = feed.get('human_name') or feed.get('name')
        url_filename = urllib.parse.unquote(feed.get('filename') or feed['url'].split('/')[-1])
        dest_path = temp_dir / url_filename

        info: Dict = {}
        checksum = download_file(feed['url'], dest_path, info=info)
        expected = feed.get('listing_size')
        changed = False
        if checksum and expected is not None and dest_path.stat().st_size != expected:
            # A truncated download would otherwise pass every later hash check
            if verbose:
                print(f"⚠ {url_filename}: got {dest_path.stat().st_size} bytes, listing says {expected}; retrying")
            info = {}
            checksum = download_file(feed['url'], dest_path, info=info)
            # The file changed on the server after the listing was read (happens on the live
            # API), even if the retry has the listed size again: keep the new file
            changed = True
        if checksum:
            # source_last_modified is the time of the stored bytes: the Last-Modified of the response
            # (equal to the listing minute for an unchanged file), else the listing time; unknown
            # if the file changed and the server gave no time
            try:
                header = datetime.strptime(_http_time(info.get('last_modified') or ''),
                                           "%Y-%m-%dT%H:%M:%SZ").strftime("%d-%b-%Y %H:%M")
            except (TypeError, ValueError):
                header = None
            if header and header != feed.get('source_last_modified'):
                feed = {**feed, 'source_last_modified': header}
            elif changed and not header:
                feed = {**feed, 'source_last_modified': None}
        if checksum:
            meta = feed.copy()
            meta['checksum'] = checksum
            meta['shard_file'] = shard_filename
            meta['archive_filename'] = url_filename
            meta.update(gtfs_stats(dest_path, coverage=counter is None))
            downloaded_metadata.append(meta)
            current_shard_files.append((dest_path, url_filename, meta))
        elif verbose:
            print(f"❌ Failed to download: {feed_name}")

    if current_shard_files:
        if verbose:
            print(f"📝 Bundling {len(current_shard_files)} feeds into {shard_filename}...")
        # Sorted, uncompressed, fixed timestamps: identical inputs give identical bytes,
        # and each feed's bytes are contiguous in the shard (see catalog offset/length)
        current_shard_files.sort(key=lambda x: x[1])
        with zipfile.ZipFile(shard_path, 'w', zipfile.ZIP_STORED) as zf:
            for file_path, arcname, meta in current_shard_files:
                zip_info = zipfile.ZipInfo(arcname, date_time=parse_http_date(meta.get('source_last_modified'))
                                           or (1980, 1, 1, 0, 0, 0))
                zip_info.compress_type = zipfile.ZIP_STORED
                size = file_path.stat().st_size
                zip_info.file_size = size
                with open(file_path, 'rb') as src, zf.open(zip_info, 'w', force_zip64=size >= (1 << 31)) as dst:
                    shutil.copyfileobj(src, dst, 1 << 20)
        locate_members(shard_path, {m['archive_filename']: m for _, _, m in current_shard_files})
        if counter is not None:
            for _, arcname, meta in current_shard_files:
                if meta.get('feed_format') == 'gtfs' and meta.get('parse_status') == 'ok':
                    counter.submit(shard_path, arcname)

    shutil.rmtree(temp_dir)
    return downloaded_metadata


def download_all_feeds(
    output_dir: Path = DEFAULT_OUTPUT_DIR,
    limit: Optional[int] = None,
    country: Optional[str] = None,
    shard_filter: Optional[str] = None,
    dry_run: bool = False,
    verbose: bool = True,
    base_url: str = DIRECTORY_URL,
    snapshot_date: Optional[str] = None,
    variant: str = "processed",
    license_source: Optional[str] = None,
    max_workers: int = 4,
    license_origin: Optional[str] = None,
    config_base_url: Optional[str] = None,
    allow_missing_feed_status: bool = False,
    coverage_workers: int = 2,
    coverage_wait_minutes: float = 5.0,
) -> tuple[int, int]:
    """
    Download all allowed GTFS feeds to a local directory.

    Args:
        output_dir: Directory to save feeds
        limit: Total limit on number of feeds to download
        country: Optional country code to filter (e.g. 'LI')
        shard_filter: Optional shard filename to filter (e.g. 'feeds_a.zip')
        dry_run: If True, only print what would be done
        verbose: If True, print progress information
        base_url: Directory listing to archive (Transitous API or a dated
            mirror snapshot); must end with '/'
        snapshot_date: Date the feeds were captured (YYYY-MM-DD); defaults to today
        variant: 'processed' or 'raw' feeds (see VARIANT_DESCRIPTIONS)
        license_source: Path or URL of the licence list; defaults to
            `<base_url>license.json`
        max_workers: Number of shards downloaded in parallel
        license_origin: Where a local licence-list copy came from (URL and
            date); recorded instead of the local path
        config_base_url: Where to take config.yml and scripts/ from
            (default: base_url)
        coverage_workers: Worker processes that count trips without stop
            times (0: leave the column empty)
        coverage_wait_minutes: Longest wait for those counts after the last
            shard; unfinished counts stay empty

    Returns:
        Tuple of (count_success, count_failed)
    """
    if variant not in VARIANT_DESCRIPTIONS:
        raise ValueError(f"variant must be one of {sorted(VARIANT_DESCRIPTIONS)}")
    if not base_url.endswith('/'):
        base_url += '/'
    license_source = license_source or f"{base_url}license.json"
    # A local copy is recorded by its origin, never by its local path
    if not license_source.startswith(("http://", "https://")) and not (license_origin or "").startswith(("http://", "https://")):
        raise ValueError(f"A local licence list ({license_source}) needs --license-origin: the URL it was copied "
                         "from and its Last-Modified time (see provenance/README.md)")
    if license_origin is None:
        license_origin = license_source
    provenance = {
        "snapshot_date": snapshot_date or datetime.now().strftime('%Y-%m-%d'),
        "source_url": base_url,
        "variant": variant,
        "variant_description": VARIANT_DESCRIPTIONS[variant],
        "license_source": license_origin,
        "archived_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        # "complete", or the filters of a partial test build; zenodo_upload.py
        # refuses to send a partial build to production Zenodo
        "scope": "complete" if not (country or shard_filter or limit) else
                 "partial: " + ", ".join(f"{k}={v}" for k, v in
                                         (("country", country), ("shard", shard_filter), ("limit", limit)) if v),
    }

    # Capture time: a dated mirror directory records when it was written (commits merged
    # later that day were not yet in use); else the end of a past snapshot day (UTC); else now
    try:
        mirror_time = mirror_capture_time(base_url)
    except requests.RequestException as e:
        print(f"❌ Could not read the mirror listing for the capture time: {e}")
        return 0, 0
    if mirror_time:
        captured = mirror_time
    elif snapshot_date and snapshot_date < datetime.now(timezone.utc).strftime('%Y-%m-%d'):
        captured = f"{snapshot_date}T23:59:59Z"
    else:
        captured = datetime.now(timezone.utc).isoformat(timespec="seconds")
    provenance["captured_before"] = captured
    provenance["software"] = software_state(captured, variant)
    # Status of each source in the Transitous feed list at that commit (catalog.csv
    # columns transitous_status and skip_reason)
    feed_status = transitous_feed_status((provenance["software"].get("transitous") or {}).get("commit"), captured)
    provenance["feed_list"] = {k: v for k, v in feed_status.items() if k not in ("files", "entries")}
    # The feed list a week earlier: a file is left out only if its entries did not change since
    before = feed_entries_before(captured) if "files" in feed_status else {}
    if before:
        provenance["feed_list_before"] = {k: v for k, v in before.items() if k != "entries"}
    if before.get("error") and not (allow_missing_feed_status or dry_run):
        print(f"❌ Could not read the Transitous feed list of {before['time']}: {before['error']}. "
              "Retry later, or pass --allow-missing-feed-status to keep every file.")
        return 0, 0
    registry_errors = (feed_status.get("registry") or {}).get("errors") or []
    if "files" in feed_status and registry_errors and not (allow_missing_feed_status or dry_run):
        # Unread registries would turn many statuses into "unknown" without notice
        print(f"❌ Could not read a feed registry: {'; '.join(registry_errors)}. Retry later (set GITHUB_TOKEN "
              "to avoid the GitHub rate limit), or pass --allow-missing-feed-status.")
        return 0, 0
    if dry_run and not allow_missing_feed_status:
        if "files" in feed_status and registry_errors:
            print(f"⚠ Could not read a feed registry ({'; '.join(registry_errors)}); a real build would stop here.")
        if before.get("error"):
            print(f"⚠ Could not read the earlier feed list ({before['error']}); a real build would stop here.")
    if "files" in feed_status:
        provenance["feed_list"]["sources"] = len(feed_status["files"])
    elif dry_run and not allow_missing_feed_status:
        print(f"⚠ Transitous feed list unavailable ({feed_status.get('error')}); a real build would stop here.")
    elif not allow_missing_feed_status:
        # Without the feed list, catalog.csv would lack transitous_status for good
        print(f"❌ Could not read the Transitous feed list: {feed_status.get('error')}. "
              "Retry later, or pass --allow-missing-feed-status to build without the status columns.")
        return 0, 0

    if verbose:
        print(f"Discovering feeds in {base_url} ({variant}); licence list: {license_source}")

    try:
        # Phase 1: Discovery & Enrichment
        html = fetch_directory_index(base_url)
        discovered_files = parse_directory_listing(html)
        license_info: Dict = {}
        license_bytes = read_bytes(license_source, license_info)
        import json
        license_data = json.loads(license_bytes)
        provenance["license_sha256"] = hashlib.sha256(license_bytes).hexdigest()
        # An empty or wrong-shaped licence list would make every file look unlisted
        if not (isinstance(license_data, list) and license_data
                and all(isinstance(e, dict) for e in license_data)
                and any(e.get("filename") for e in license_data)):
            raise ValueError(f"{license_source} is not a non-empty Transitous licence list")
        provenance["license_time"] = license_list_time(license_origin, license_info.get("last_modified"),
                                                       is_copy=license_origin != license_source)

        # Get allowed feeds from license.json as baseline. Entries without a source URL still
        # count as listed: membership comes from the file names alone.
        allowed_feeds_baseline = get_allowed_feeds(license_data)
        have = {f.get("filename") for f in allowed_feeds_baseline}
        allowed_feeds_baseline += [dict(e) for e in license_data
                                   if e.get("filename") and e.get("filename") not in have]

        # Enrich discovered files with baseline metadata
        all_feeds = enrich_file_metadata(discovered_files, allowed_feeds_baseline, base_url=base_url)

    except (requests.RequestException, OSError, ValueError) as e:
        print(f"❌ Failed to fetch discovery or license data: {e}")
        return 0, 0

    provenance["files_in_listing"] = len(discovered_files)
    provenance["files_not_in_license_list"] = sum(1 for f in all_feeds if not f.get("in_license_list"))
    
    # Filter by country if specified
    if country:
        country = country.upper()
        if verbose:
            print(f"Filtering feeds for country code: {country}")
        all_feeds = [
            f for f in all_feeds 
            if f.get('country_code', '').upper() == country or 
               f.get('country_code', '').upper().startswith(f"{country}-")
        ]
    
    # Files that Transitous did not use on the capture date are listed in not_archived.csv,
    # not stored. Two independent signals must agree: the feed list (source skipped or gone)
    # and the licence list that the Transitous import wrote (file not listed). With an
    # unreadable feed list (--allow-missing-feed-status) every file is kept.
    apply_feed_status(all_feeds, feed_status)
    mark_unchanged(all_feeds, feed_status, before)
    # The MOTIS configuration of the import, where the source has one (processed snapshots and
    # the live API): a file it names is kept whatever the feed list says
    motis = motis_config_paths(f"{config_base_url or base_url}config.yml")
    provenance["motis_config"] = {k: (len(v) if k == "paths" else v) for k, v in motis.items()}
    for f in all_feeds:
        f["in_motis_config"] = (f.get("archive_filename") or f.get("filename", "")) in set(motis.get("paths") or [])
    lic_time = provenance.get("license_time")
    if "files" not in feed_status:
        provenance["exclusion"] = {"applied": False, "reason": "the Transitous feed list could not be read"}
    elif "entries" not in before:
        provenance["exclusion"] = {"applied": False, "reason": (
            "the Transitous feed list of a week before the capture could not be read")}
    elif registry_errors:
        provenance["exclusion"] = {"applied": False, "reason": (
            f"a feed registry could not be read ({'; '.join(registry_errors)})")}
    elif not lic_time:
        provenance["exclusion"] = {"applied": False, "reason": "the time of the licence list is unknown"}
    elif _utc(lic_time) > _utc(captured):
        provenance["exclusion"] = {"applied": False, "reason": (
            f"the licence list ({lic_time}) is newer than the capture time ({captured}), so it may "
            "not show which files Transitous used on the capture date")}
    elif _utc(captured) - _utc(lic_time) > MAX_LICENSE_AGE:
        provenance["exclusion"] = {"applied": False, "reason": (
            f"the licence list ({lic_time}) is more than two days older than the capture time ({captured}), "
            "so it may not show which files Transitous used on the capture date")}
    else:
        provenance["exclusion"] = {"applied": True, "reason": (
            f"licence list of {lic_time}, Transitous feed list at the capture time {captured} "
            f"and at {before['time']}")}
    if provenance["exclusion"]["applied"]:
        all_feeds, not_archived = split_unused(all_feeds)
    else:
        not_archived = []
        if verbose:
            print(f"ℹ No files left out: {provenance['exclusion']['reason']}")
    if shard_filter:   # a partial test build lists only the left-out files of its own shard
        not_archived = [f for f in not_archived if shard_of(f) == shard_filter]
    provenance["files_not_archived"] = len(not_archived)

    if verbose:
        print(f"Found {len(all_feeds)} feeds discovered for archival")
    
    # Group feeds by shard
    shards = {}
    for feed in all_feeds:
        shard = shard_of(feed)
        
        # Filter by shard if requested
        if shard_filter and shard != shard_filter:
            continue
            
        if shard not in shards:
            shards[shard] = []
        shards[shard].append(feed)

    if verbose:
        print(f"Grouped into {len(shards)} shards")

    if dry_run:
        print("\n[DRY RUN] Would process the following shards and feeds:")
        for shard, feeds in shards.items():
            print(f"  📦 {shard}: {len(feeds)} feeds")
            if verbose and len(feeds) < 10:  # Don't spam if many
                for f in feeds:
                    print(f"    • {f.get('name')}: {f['url']}")
        return len(all_feeds), 0
    
    # A fresh directory, so no file of an earlier build can end up in this version
    output_dir = Path(output_dir)
    if output_dir.exists() and any(output_dir.iterdir()):
        print(f"❌ Output directory {output_dir} is not empty; use a new one for each build.")
        return 0, 0
    output_dir.mkdir(parents=True, exist_ok=True)
    
    # Keep the exact licence-list bytes used for attribution
    (output_dir / "license.json").write_bytes(license_bytes)
    if verbose:
        print("✓ Saved license.json")

    # Transitous import configuration and Lua scripts, when the source has them
    # (processed mirror snapshots and the live API do; raw mirror snapshots do not)
    archive_transitous_config(config_base_url or base_url, output_dir, verbose=verbose)

    # Process shards in parallel
    downloaded_feeds_metadata = []
    
    # Apply limit globally if needed
    if limit:
        count = 0
        limited_shards = {}
        for shard, feeds in shards.items():
            shard_feeds = []
            for f in feeds:
                if count < limit:
                    shard_feeds.append(f)
                    count += 1
                else:
                    break
            if shard_feeds:
                limited_shards[shard] = shard_feeds
            if count >= limit:
                break
        shards = limited_shards

    if country or shard_filter or limit:
        # files_in_listing and files_not_in_license_list count the whole source server;
        # this counts the files that the partial build's filters selected (after --limit)
        provenance["files_in_partial_scope"] = len(not_archived) + sum(len(v) for v in shards.values())

    # Using ThreadPoolExecutor for shard-level parallelism
    # Max workers set to 4 to avoid overwhelming the server/disk
    counter = CoverageCounter(coverage_workers, coverage_wait_minutes)
    try:
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = {
                executor.submit(process_shard, shard, feeds, output_dir, verbose, counter): shard
                for shard, feeds in shards.items()
            }

            for future in futures:
                try:
                    shard_metadata = future.result()
                    downloaded_feeds_metadata.extend(shard_metadata)
                except Exception as e:
                    shard_name = futures[future]
                    print(f"❌ Error processing shard {shard_name}: {e}")
        coverage, provenance["trips_without_stop_times"] = counter.collect(verbose)
    finally:
        counter.stop()
    for meta in downloaded_feeds_metadata:
        if meta.get('archive_filename') in coverage:
            meta['trips_without_stop_times'] = coverage[meta['archive_filename']]

    success_count = len(downloaded_feeds_metadata)
    fail_count = sum(len(feeds) for feeds in shards.values()) - success_count
    
    if fail_count:
        # Do not write metadata for an incomplete package
        return success_count, fail_count

    provenance["feeds_archived"] = success_count
    metadata.write_catalog(output_dir / "catalog.csv", downloaded_feeds_metadata)
    metadata.write_not_archived(output_dir / "not_archived.csv", not_archived)
    generate_license_md(output_dir / "01_LICENSE.md", downloaded_feeds_metadata, provenance=provenance)
    metadata.write_all(output_dir, provenance)
    if verbose:
        print("✓ Wrote catalog.csv, 01_LICENSE.md, README, Data Package, Croissant, CITATION.cff, scripts, sha256sums.txt")

    if verbose:
        print(f"\n{'=' * 40}")
        print(f"Download complete!")
        print(f"Target directory: {output_dir}")
        print(f"Successfully downloaded: {success_count} feeds")
        if fail_count > 0:
            print(f"Failed to download: {fail_count} feeds")
            
    return success_count, fail_count


def main():
    """CLI entry point."""
    parser = argparse.ArgumentParser(
        description="Build one dated snapshot version of Transitous timetable feeds for Zenodo."
    )
    parser.add_argument(
        "-o", "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help="New, empty directory where the archiver writes the version files."
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="List the shards and feeds without downloading files."
    )
    parser.add_argument(
        "-l", "--limit",
        type=int,
        default=None,
        help="Stop after this maximum number of feeds (for small tests)."
    )
    parser.add_argument(
        "-c", "--country",
        type=str,
        default=None,
        help="Include only feeds for this ISO 3166-1 alpha-2 country code (for example, MD)."
    )
    
    parser.add_argument(
        "-s", "--shard",
        type=str,
        default=None,
        help="Include only feeds that belong to this shard file (for example, feeds_a.zip)."
    )
    
    parser.add_argument(
        "-q", "--quiet",
        action="store_true",
        help="Hide progress messages."
    )
    parser.add_argument(
        "--mirror-snapshot",
        metavar="YYYY-MM-DD",
        default=None,
        help=f"Archive a dated weekly snapshot from {MIRROR_BASE_URL} instead of the live Transitous server."
    )
    parser.add_argument(
        "--live-raw",
        action="store_true",
        help=f"Archive live unprocessed feeds from {RAW_DIRECTORY_URL} with the live licence list, config.yml, and Lua scripts."
    )
    parser.add_argument(
        "--base-url",
        default=None,
        help="Archive feeds from a custom directory URL (overrides --mirror-snapshot)."
    )
    parser.add_argument(
        "--snapshot-date",
        default=None,
        help="Set the capture date recorded in the version metadata (default: mirror date or today)."
    )
    parser.add_argument(
        "--variant",
        choices=sorted(VARIANT_DESCRIPTIONS),
        default=None,
        help=f"Set the feed variant to processed or raw (default: processed; raw for mirror snapshots from {MIRROR_RAW_SINCE} onward)."
    )
    parser.add_argument(
        "--license-json",
        default=None,
        help="Local path or URL of the Transitous license.json file (required for raw mirror snapshots)."
    )
    parser.add_argument(
        "--license-origin",
        default=None,
        help="Original URL and Last-Modified time of a local --license-json file, for example 'https://api.transitous.org/gtfs/license.json (Last-Modified Mon, 30 Nov 2026 03:08:48 GMT)'."
    )
    parser.add_argument(
        "--allow-missing-feed-status",
        action="store_true",
        help="Build even if the Transitous feed list (feeds/*.json) or a feed registry (Mobility Database, "
             "Transitland Atlas) cannot be read; the affected status columns then stay empty and no file is left out "
             "on that basis."
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=None,
        help="Number of shards to download in parallel (default: 4 for the live server, 1 for the mirror)."
    )
    parser.add_argument(
        "--coverage-workers",
        type=int,
        default=2,
        help="Worker processes that count trips without stop times while the build runs (0: leave "
             "trips_without_stop_times empty)."
    )
    parser.add_argument(
        "--coverage-wait-minutes",
        type=float,
        default=5.0,
        help="Longest wait for those counts after the last shard is written; feeds still uncounted keep "
             "an empty value, so the count adds at most this long to the build."
    )

    args = parser.parse_args()

    base_url = DIRECTORY_URL
    snapshot_date = args.snapshot_date
    variant = args.variant or "processed"
    workers = args.workers or 4
    if args.mirror_snapshot:
        datetime.strptime(args.mirror_snapshot, "%Y-%m-%d")  # validate
        base_url = f"{MIRROR_BASE_URL}{args.mirror_snapshot}/"
        snapshot_date = snapshot_date or args.mirror_snapshot
        variant = args.variant or ("raw" if args.mirror_snapshot >= MIRROR_RAW_SINCE else "processed")
        workers = args.workers or 1  # a volunteer's server: one stream at a time
    license_json = args.license_json
    config_base_url = None
    if args.live_raw:
        if args.mirror_snapshot:
            parser.error("--live-raw and --mirror-snapshot are mutually exclusive")
        base_url = RAW_DIRECTORY_URL
        variant = "raw"
        license_json = license_json or f"{DIRECTORY_URL}license.json"
        config_base_url = DIRECTORY_URL
    if args.base_url:
        base_url = args.base_url

    success, failed = download_all_feeds(
        output_dir=args.output_dir,
        limit=args.limit,
        country=args.country,
        shard_filter=args.shard,
        dry_run=args.dry_run,
        verbose=not args.quiet,
        base_url=base_url,
        snapshot_date=snapshot_date,
        variant=variant,
        license_source=license_json,
        max_workers=workers,
        license_origin=args.license_origin,
        config_base_url=config_base_url,
        allow_missing_feed_status=args.allow_missing_feed_status,
        coverage_workers=args.coverage_workers,
        coverage_wait_minutes=args.coverage_wait_minutes,
    )
    if failed:
        print(f"❌ {failed} feeds failed to download; the package is incomplete.")
        sys.exit(1)
    
    if success == 0 and not args.dry_run:
        print("❌ No feeds were archived (discovery failed or the filters matched nothing).")
        sys.exit(1)


if __name__ == "__main__":
    main()
