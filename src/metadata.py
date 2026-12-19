#!/usr/bin/env python3
"""
Catalog and machine-readable metadata for one archive version.

One table definition (CATALOG_FIELDS) drives catalog.csv, the Data Package
table schema and the Croissant record set, so the three cannot drift apart.

`write_all(directory, provenance, identifiers=None)` writes every metadata
file. archive.py calls it without identifiers; zenodo_upload.py calls
`stamp(directory, identifiers)` after Zenodo has reserved the DOI and before
the files are uploaded, so README, CITATION.cff, datapackage.json,
croissant.json and the download client carry the record's own DOI and ID.
"""

import csv
import hashlib
import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional

REPO_URL = "https://github.com/e-kotov/transitous-gtfs-netex-archive"
CURATOR = {
    "name": "Kotov, Egor",
    "given": "Egor",
    "family": "Kotov",
    "orcid": "0000-0001-6690-5345",
    "affiliation": "TU Dortmund University",
    "ror": "01k97gp34",
}
CLIENT_FILE = "transitous_archive.py"
METADATA_LICENSE = "CC0-1.0"   # catalog, README, metadata files (as Transitous' own metadata)
SCRIPT_LICENSE = "MIT"         # download client and scripts

# name, Data Package type, Croissant dataType, description, constraints
CATALOG_FIELDS = [
    ("archive_filename", "string", "sc:Text",
     "Feed file name served by Transitous in the form <region>_<source>.<format>.zip. "
     "This name stays stable across versions and identifies a feed over time.", {"required": True, "unique": True}),
    ("shard_file", "string", "sc:Text", "Name of the uncompressed ZIP shard in this version that holds the feed.", {"required": True}),
    ("offset", "integer", "sc:Integer",
     "Byte offset where the feed starts inside shard_file. Each feed is stored without compression, so "
     "bytes offset through offset+length-1 equal the exact feed file. Fetch this byte range with an "
     "HTTP Range request.", {"required": True, "minimum": 0}),
    ("length", "integer", "sc:Integer", "Size of the feed file in bytes.", {"required": True, "minimum": 0}),
    ("sha256", "string", "sc:Text", "SHA-256 checksum of the feed file.",
     {"required": True, "pattern": "^[0-9a-f]{64}$"}),
    ("feed_format", "string", "sc:Text", "Timetable format of the feed: gtfs or netex.", {"required": True, "enum": ["gtfs", "netex"]}),
    ("feed_name", "string", "sc:Text", "Human-readable name of the feed from license.json.", {}),
    ("region_code", "string", "sc:Text",
     "Lowercase Transitous region prefix from archive_filename. It is an ISO 3166-1 alpha-2 country "
     "code, with an optional ISO 3166-2 subdivision code.", {"required": True}),
    ("country_code", "string", "sc:Text",
     "ISO 3166-1 alpha-2 country code from license.json. Transitous also uses EU for Europe-wide feeds "
     "and XK for Kosovo.", {}),
    ("country_name", "string", "sc:Text", "Country name from license.json.", {}),
    ("license_spdx", "string", "sc:Text", "SPDX licence identifier stated for the feed in license.json, if present.", {}),
    ("license_url", "string", "sc:URL", "URL of the licence or terms of use stated for the feed in license.json, if present.", {}),
    ("publisher_name", "string", "sc:Text", "Name of the feed publisher from license.json or feed_info.txt.", {}),
    ("attribution_text", "string", "sc:Text",
     "Attribution text or use conditions stated for the feed in license.json, such as required credit "
     "lines or non-commercial rules.", {}),
    ("file_licenses", "string", "sc:Text",
     "Licences that apply to single files inside the feed when they differ from license_spdx. "
     "Entries use 'file: SPDX' pairs separated by '; ', for example 'shapes.txt: ODbL-1.0'.", {}),
    ("source_url", "string", "sc:URL",
     "Upstream URL from which Transitous downloads the feed. Access-key query values such as api_key "
     "or token are replaced with REDACTED. The file license.json keeps the URLs as Transitous published them.", {}),
    ("source_last_modified", "datetime", "sc:DateTime",
     "UTC timestamp when the file last changed in the source directory listing, at minute precision. If the "
     "file changed on the server while the archiver read it, the Last-Modified time of the downloaded file, or "
     "empty if the server gave none.", {}),
    ("in_license_list", "boolean", "sc:Boolean",
     "True when the snapshot's license.json lists the file, and false otherwise. Unlisted files have no "
     "attribution metadata.", {"required": True}),
    ("transitous_status", "string", "sc:Text",
     "Status of the feed's source in the Transitous feed list (feeds/*.json) at the Transitous commit "
     "of the capture date: active, skipped, or not_in_feed_list. Empty when the status is unknown: the feed "
     "list or a feed registry could not be read, the region's file in the feed list did not parse, or a "
     "Mobility Database or Transitland ID is missing from its registry. When the version applies the rule "
     "(transitous_snapshot.exclusion in datapackage.json), files that are skipped or not in the feed list, and "
     "were so in the same way seven days earlier, are not named in the MOTIS config.yml, and are also missing from "
     "license.json are listed in "
     "not_archived.csv instead of being archived.", {}),
    ("skip_reason", "string", "sc:Text",
     "Reason that Transitous gives for a skipped source, such as 'Feed is expired according to metadata'.", {}),
    ("source_type", "string", "sc:Text",
     "How Transitous finds the feed: http or ftp (direct URL), mobility-database (Mobility Database ID), "
     "or transitland-atlas (Transitland feed ID). Empty for files that are not in the feed list, and when the "
     "feed list or the region's file in it could not be read.", {}),
    ("registry_id", "string", "sc:Text",
     "Feed ID in the Mobility Database (such as mdb-1847, tld-767, jbda-...) or in the Transitland Atlas "
     "(such as f-dqc-wmata~bus), when Transitous takes the feed from one of these registries. Use it to look up "
     "the registry's version history and checks of the feed.", {}),
    ("parse_status", "string", "sc:Text",
     "Value ok when the archiver read the GTFS tables. Otherwise, this field gives the reason "
     "(such as not_parsed_netex, bad_zip, or missing_stops_txt) and the statistics columns stay empty.", {"required": True}),
    ("service_start", "date", "sc:Date",
     "Earliest service date found in calendar.txt start_date or added dates in calendar_dates.txt.", {}),
    ("service_end", "date", "sc:Date",
     "Latest service date found in calendar.txt end_date or added dates in calendar_dates.txt. "
     "Dates follow the publisher's values, including placeholders such as 2100-01-01. "
     "Dates outside 1990-2100 or invalid calendar dates are left empty.", {}),
    ("agency_count", "integer", "sc:Integer", "Number of data rows in agency.txt.", {"minimum": 0}),
    ("route_count", "integer", "sc:Integer", "Number of data rows in routes.txt.", {"minimum": 0}),
    ("trip_count", "integer", "sc:Integer", "Number of data rows in trips.txt.", {"minimum": 0}),
    ("stop_count", "integer", "sc:Integer", "Number of data rows in stops.txt across all location types.", {"minimum": 0}),
    ("min_lon", "number", "sc:Float",
     "Western bound of stop coordinates in WGS 84 degrees. For feeds with at least 1,000 located stops, "
     "the archiver ignores the extreme 0.1% of longitudes and latitudes at each end to exclude misplaced "
     "stops. Smaller feeds are not trimmed.", {"minimum": -180, "maximum": 180}),
    ("min_lat", "number", "sc:Float", "Southern bound of stop coordinates in WGS 84 degrees; uses the same trimming rule as min_lon.", {"minimum": -90, "maximum": 90}),
    ("max_lon", "number", "sc:Float", "Eastern bound of stop coordinates in WGS 84 degrees; uses the same trimming rule as min_lon.", {"minimum": -180, "maximum": 180}),
    ("max_lat", "number", "sc:Float", "Northern bound of stop coordinates in WGS 84 degrees; uses the same trimming rule as min_lon.", {"minimum": -90, "maximum": 90}),
    ("trips_without_stop_times", "integer", "sc:Integer",
     "Number of distinct trip IDs in trips.txt that have no row in stop_times.txt. Such trips cannot be "
     "routed. A large value, especially when the missing trips are the last trip IDs of a stop_times.txt "
     "sorted by trip_id, can mean that the publisher's stop_times.txt was cut short. Empty when trips.txt "
     "or stop_times.txt or their trip_id column is missing or unreadable (not_countable in "
     "transitous_snapshot.trips_without_stop_times of datapackage.json), or when the count did not finish "
     "within the build's time limit (not_counted_feeds there). Last column of catalog.csv, added in December "
     "2026, so that readers by position are not shifted.", {"minimum": 0}),
]
CATALOG_COLUMNS = [f[0] for f in CATALOG_FIELDS]

VARIANT_TITLES = {"processed": "processed feeds", "raw": "unprocessed source feeds"}

FILE_DESCRIPTIONS = {
    "00_README.md": "Overview of the version, download commands, provenance, caveats, and citation.",
    "01_LICENSE.md": "Per-feed licence and attribution statements generated from license.json.",
    "catalog.csv": "One row per feed with its shard, byte range, SHA-256, licence, source URL, and GTFS statistics.",
    "not_archived.csv": "Files on the source server that this version leaves out because Transitous did not use them on the capture date (skipped sources, or files of removed sources), with the reason.",
    "license.json": "Unchanged copy of the Transitous licence and attribution list for this snapshot (CC0 1.0, Transitous).",
    "datapackage.json": "Frictionless Data Package v2 descriptor containing the catalog.csv table schema and snapshot provenance.",
    "croissant.json": "Croissant 1.1 JSON-LD dataset description for the version and catalog.csv.",
    "CITATION.cff": "Citation metadata for this version in Citation File Format 1.2.0.",
    "sha256sums.txt": "SHA-256 checksums for every other file in this version.",
    "config.yml": "MOTIS import configuration generated by Transitous for this snapshot.",
    "transitous_scripts.zip": "Per-feed Lua scripts that MOTIS runs during timetable import for this snapshot.",
    CLIENT_FILE: "Python 3.8+ download client (standard library only) to pick a version by date, fetch selected feeds by byte range, and verify checksums.",
    "download_all.sh": "POSIX shell script (macOS and Linux, requires curl) to download and verify every file in this version.",
}


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


# ---------------------------------------------------------------- catalog

def iso_listing_time(value: Optional[str]) -> str:
    """'30-Nov-2026 14:59' (nginx autoindex, UTC) -> '2026-11-30T14:59:00Z'."""
    if not value:
        return ""
    try:
        return datetime.strptime(value, "%d-%b-%Y %H:%M").strftime("%Y-%m-%dT%H:%M:00Z")
    except ValueError:
        return ""


_SECRET_PARAM = re.compile(
    r"([?&](?:api[_-]?key|apikey|key|token|access[_-]?token|subscription-key|secret|password)=)[^&#\s]+", re.I)


def redact_url(url: str) -> str:
    """Hide access keys in a source URL (the archive is permanent and widely mirrored)."""
    return _SECRET_PARAM.sub(r"\1REDACTED", url or "")


def _file_licenses(feed: Dict) -> str:
    fl = feed.get("file-licenses") or {}
    if not isinstance(fl, dict):
        return ""
    return "; ".join(f"{name}: {(v or {}).get('spdx_license_identifier') or (v or {}).get('license_url') or '?'}"
                     for name, v in sorted(fl.items()))


def catalog_row(feed: Dict) -> Dict[str, str]:
    """Map archive.py feed metadata to catalog columns (all strings)."""
    publisher = feed.get("publisher") or {}
    filename = feed.get("archive_filename", "")
    row = {
        "archive_filename": filename,
        "shard_file": feed.get("shard_file", ""),
        "offset": feed.get("offset", ""),
        "length": feed.get("length", ""),
        "sha256": feed.get("checksum", ""),
        "feed_format": feed.get("feed_format") or ("netex" if filename.endswith(".netex.zip") else "gtfs"),
        "feed_name": feed.get("human_name") or "",
        "region_code": filename.split("_", 1)[0].lower() if "_" in filename else "",
        "country_code": (feed.get("country_code") or "").upper() if feed.get("in_license_list") else "",
        "country_name": feed.get("country_name", "") if feed.get("in_license_list") else "",
        "license_spdx": feed.get("spdx_license_identifier", "") or "",
        "license_url": feed.get("license_url", "") or "",
        "publisher_name": publisher.get("name", "") if isinstance(publisher, dict) else "",
        "attribution_text": " ".join((feed.get("attribution_text") or "").split()),
        "file_licenses": _file_licenses(feed),
        "source_url": redact_url(feed.get("source", "")) if feed.get("in_license_list") else "",
        "source_last_modified": iso_listing_time(feed.get("source_last_modified")),
        "in_license_list": "true" if feed.get("in_license_list") else "false",
        "transitous_status": feed.get("transitous_status", "") or "",
        "skip_reason": feed.get("skip_reason", "") or "",
        "source_type": feed.get("source_type", "") or "",
        "registry_id": feed.get("registry_id", "") or "",
    }
    for key in ("parse_status", "service_start", "service_end", "agency_count", "route_count",
                "trip_count", "trips_without_stop_times", "stop_count", "min_lon", "min_lat", "max_lon", "max_lat"):
        value = feed.get(key)
        row[key] = "" if value is None else str(value)
    return {k: str(v) for k, v in row.items()}


def write_catalog(path: Path, feeds: List[Dict]) -> None:
    rows = sorted((catalog_row(f) for f in feeds if f.get("checksum")), key=lambda r: r["archive_filename"])
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=CATALOG_COLUMNS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


NOT_ARCHIVED_COLUMNS = ["archive_filename", "transitous_status", "skip_reason", "source_type", "registry_id",
                        "source_last_modified", "listing_size", "in_license_list"]


def not_archived_fields() -> List[tuple]:
    """(name, Data Package type, Croissant type, description) of the not_archived.csv columns;
    columns shared with catalog.csv use its definition."""
    catalog = {f[0]: f for f in CATALOG_FIELDS}
    out = []
    for n in NOT_ARCHIVED_COLUMNS:
        if n == "listing_size":
            out.append((n, "integer", "sc:Integer", "File size in bytes from the source directory listing."))
        elif n == "source_last_modified":
            out.append((n, "datetime", "sc:DateTime",
                        "UTC timestamp when the file last changed, from the source directory listing (the file "
                        "was not downloaded)."))
        elif n == "archive_filename":
            out.append((n, "string", "sc:Text", "File name on the source server."))
        else:
            out.append(catalog[n][:4])
    return out


def write_not_archived(path: Path, feeds: List[Dict]) -> None:
    """Files on the server that this version leaves out because Transitous did not use them."""
    rows = sorted(({
        "archive_filename": f.get("archive_filename") or f.get("filename", ""),
        "transitous_status": f.get("transitous_status", ""),
        "skip_reason": f.get("skip_reason", ""),
        "source_type": f.get("source_type", ""),
        "registry_id": f.get("registry_id", ""),
        "source_last_modified": iso_listing_time(f.get("source_last_modified")),
        "listing_size": "" if f.get("listing_size") is None else str(f.get("listing_size")),
        "in_license_list": "true" if f.get("in_license_list") else "false",
    } for f in feeds), key=lambda r: r["archive_filename"])
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=NOT_ARCHIVED_COLUMNS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def read_catalog(path: Path) -> List[Dict[str, str]]:
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


# ---------------------------------------------------------------- helpers

def _ids(identifiers: Optional[Dict]) -> Dict:
    return identifiers or {}


def _file_url(ids: Dict, name: str) -> str:
    """Absolute Zenodo URL once the record ID is known, else the relative name."""
    if ids.get("record_url"):
        return f"{ids['record_url']}/files/{name}?download=1"
    return name


def _summary(prov: Dict, rows: List[Dict[str, str]]) -> Dict:
    ok = [r for r in rows if r["parse_status"] == "ok" and r["min_lon"]]
    starts = sorted(r["service_start"] for r in rows if r["service_start"])
    ends = sorted(r["service_end"] for r in rows if r["service_end"])
    lic = sum(1 for r in rows if r["license_spdx"] or r["license_url"])
    return {
        "feeds": len(rows),
        "gtfs": sum(1 for r in rows if r["feed_format"] == "gtfs"),
        "netex": sum(1 for r in rows if r["feed_format"] == "netex"),
        "parsed": sum(1 for r in rows if r["parse_status"] == "ok"),
        "regions": len({r["region_code"] for r in rows}),
        "countries": len({r["region_code"].split("-")[0] for r in rows}),
        "unlisted": sum(1 for r in rows if r["in_license_list"] == "false"),
        "no_license": len(rows) - lic,
        "bytes": sum(int(r["length"] or 0) for r in rows),
        "service_start_min": starts[0] if starts else None,
        "service_end_max": ends[-1] if ends else None,
        "bbox": (min(float(r["min_lon"]) for r in ok), min(float(r["min_lat"]) for r in ok),
                 max(float(r["max_lon"]) for r in ok), max(float(r["max_lat"]) for r in ok)) if ok else None,
    }


def _files(directory: Path) -> List[str]:
    return sorted(p.name for p in directory.iterdir() if p.is_file() and not p.name.startswith("."))


def _title(prov: Dict) -> str:
    return f"Transitous GTFS and NeTEx Archive: {VARIANT_TITLES[prov['variant']]} ({prov['snapshot_date']})"


# ---------------------------------------------------------------- Data Package

def write_datapackage(directory: Path, prov: Dict, ids: Optional[Dict] = None) -> None:
    ids = _ids(ids)
    rows = read_catalog(directory / "catalog.csv")
    fields = []
    for name, dp_type, _, description, constraints in CATALOG_FIELDS:
        field = {"name": name, "type": dp_type, "description": description}
        if dp_type == "datetime":
            field["format"] = "%Y-%m-%dT%H:%M:%SZ"
        if constraints:
            field["constraints"] = dict(constraints)
        fields.append(field)
    shards = sorted({r["shard_file"] for r in rows})
    resources = [{
        "name": "catalog",
        "path": "catalog.csv",
        "type": "table",
        "format": "csv",
        "mediatype": "text/csv",
        "encoding": "utf-8",
        "title": "Feed catalog",
        "description": FILE_DESCRIPTIONS["catalog.csv"],
        "hash": "sha256:" + sha256_file(directory / "catalog.csv"),
        "bytes": (directory / "catalog.csv").stat().st_size,
        "schema": {"fields": fields, "primaryKey": ["archive_filename"],
                   "missingValues": [""]},
        "licenses": [{"name": METADATA_LICENSE, "path": "https://creativecommons.org/publicdomain/zero/1.0/"}],
    }]
    for shard in shards:
        resources.append({
            "name": shard[:-4].replace("_", "-"),
            "path": shard,
            "format": "zip",
            "mediatype": "application/zip",
            "description": "Uncompressed ZIP shard containing the unchanged feed files whose catalog.csv rows name this shard_file.",
            "hash": "sha256:" + sha256_file(directory / shard),
            "bytes": (directory / shard).stat().st_size,
            "licenses": [{"name": "various", "path": "01_LICENSE.md",
                          "title": "Each feed keeps the licence stated by its publisher; some feeds state no licence."}],
        })
    if (directory / "not_archived.csv").exists():
        resources.append({
            "name": "not-archived",
            "type": "table",
            "path": "not_archived.csv",
            "format": "csv",
            "mediatype": "text/csv",
            "encoding": "utf-8",
            "description": FILE_DESCRIPTIONS["not_archived.csv"],
            "hash": "sha256:" + sha256_file(directory / "not_archived.csv"),
            "bytes": (directory / "not_archived.csv").stat().st_size,
            "licenses": [{"name": METADATA_LICENSE, "path": "https://creativecommons.org/publicdomain/zero/1.0/"}],
            "schema": {"fields": [
                {"name": n, "type": t, "description": d, **({"format": "%Y-%m-%dT%H:%M:%SZ"} if t == "datetime" else {})}
                for n, t, _, d in not_archived_fields()],
                "primaryKey": ["archive_filename"], "missingValues": [""]},
        })
    for extra, mediatype in (("license.json", "application/json"), ("config.yml", "application/yaml"),
                             ("transitous_scripts.zip", "application/zip")):
        if (directory / extra).exists():
            resources.append({
                "name": extra.replace(".", "-").replace("_", "-"),
                "path": extra,
                "mediatype": mediatype,
                "description": FILE_DESCRIPTIONS[extra],
                "hash": "sha256:" + sha256_file(directory / extra),
                "bytes": (directory / extra).stat().st_size,
            })
    variant = prov["variant"]
    sources = [{"title": f"Transitous {VARIANT_TITLES[variant]}", "path": prov["source_url"]}]
    if prov.get("license_source"):
        # license_source may be "URL (Last-Modified ...)"; path takes the URL only
        lic_url = prov["license_source"].split(" ", 1)[0]
        source = {"title": f"Transitous licence list: {prov['license_source']}"}
        if lic_url.startswith(("http://", "https://")):
            source["path"] = lic_url
        sources.append(source)
    contributors = [
        {"title": "Transitous contributors", "path": "https://transitous.org", "roles": ["creator"]},
        {"title": "Egor Kotov", "path": f"https://orcid.org/{CURATOR['orcid']}",
         "organization": CURATOR["affiliation"], "roles": ["creator", "contact"]},
    ]
    dp = {
        "$schema": "https://datapackage.org/profiles/2.0/datapackage.json",
        "name": f"transitous-gtfs-netex-archive-{variant}",
        "title": _title(prov),
        "description": (f"Snapshot of the Transitous {VARIANT_TITLES[variant]} captured on "
                        f"{prov['snapshot_date']}. {prov['variant_description']} Each feed file sits unchanged "
                        "inside an uncompressed ZIP shard. The file catalog.csv lists the shard, byte range, "
                        "and SHA-256 checksum for each feed."),
        "version": prov["snapshot_date"],
        "created": prov["archived_at"],
        "homepage": ids.get("record_url") or REPO_URL,
        "keywords": ["public transport", "GTFS", "NeTEx", "timetables", "transit", "Transitous", "archive"],
        "contributors": contributors,
        "sources": sources,
        # Mixed rights: no single licence covers the package. The feeds keep their
        # publishers' licences; catalog and metadata are CC0 (set on the catalog
        # resource); the download scripts are MIT (stated in each script).
        "licenses": [
            {"name": "various", "path": "01_LICENSE.md",
             "title": "Mixed rights: each feed keeps its publisher's licence (some feeds state no licence); "
                      "catalog and metadata files are CC0-1.0; download scripts are MIT."},
        ],
        "transitous_snapshot": prov,
        "resources": resources,
    }
    if ids.get("doi"):
        dp["id"] = f"https://doi.org/{ids['doi']}"
    (directory / "datapackage.json").write_text(json.dumps(dp, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


# ---------------------------------------------------------------- Croissant

def write_croissant(directory: Path, prov: Dict, ids: Optional[Dict] = None) -> None:
    ids = _ids(ids)
    rows = read_catalog(directory / "catalog.csv")
    s = _summary(prov, rows)
    context = {
        "@language": "en", "@vocab": "https://schema.org/", "sc": "https://schema.org/",
        "cr": "http://mlcommons.org/croissant/", "rai": "http://mlcommons.org/croissant/RAI/",
        "dct": "http://purl.org/dc/terms/", "citeAs": "cr:citeAs", "column": "cr:column",
        "conformsTo": "dct:conformsTo", "data": {"@id": "cr:data", "@type": "@json"},
        "dataType": {"@id": "cr:dataType", "@type": "@vocab"},
        "examples": {"@id": "cr:examples", "@type": "@json"}, "extract": "cr:extract", "field": "cr:field",
        "fileProperty": "cr:fileProperty", "fileObject": "cr:fileObject", "fileSet": "cr:fileSet",
        "format": "cr:format", "includes": "cr:includes", "isLiveDataset": "cr:isLiveDataset",
        "jsonPath": "cr:jsonPath", "key": "cr:key", "md5": "cr:md5", "parentField": "cr:parentField",
        "path": "cr:path", "recordSet": "cr:recordSet", "references": "cr:references", "regex": "cr:regex",
        "repeated": "cr:repeated", "replace": "cr:replace", "samplingRate": "cr:samplingRate",
        "separator": "cr:separator", "source": "cr:source", "subField": "cr:subField",
        "transform": "cr:transform", "equivalentProperty": "cr:equivalentProperty",
    }
    distribution = [{
        "@type": "cr:FileObject", "@id": "catalog.csv", "name": "catalog.csv",
        "description": FILE_DESCRIPTIONS["catalog.csv"],
        "contentUrl": _file_url(ids, "catalog.csv"), "encodingFormat": "text/csv",
        "contentSize": f"{(directory / 'catalog.csv').stat().st_size} B",
        "sha256": sha256_file(directory / "catalog.csv"),
    }]
    for shard in sorted({r["shard_file"] for r in rows}):
        distribution.append({
            "@type": "cr:FileObject", "@id": shard, "name": shard,
            "description": "Uncompressed ZIP shard containing unchanged feed files; catalog.csv gives the byte range for each feed.",
            "contentUrl": _file_url(ids, shard), "encodingFormat": "application/zip",
            "contentSize": f"{(directory / shard).stat().st_size} B", "sha256": sha256_file(directory / shard),
        })
    if (directory / "not_archived.csv").exists():
        distribution.append({
            "@type": "cr:FileObject", "@id": "not_archived.csv", "name": "not_archived.csv",
            "description": FILE_DESCRIPTIONS["not_archived.csv"],
            "contentUrl": _file_url(ids, "not_archived.csv"), "encodingFormat": "text/csv",
            "contentSize": f"{(directory / 'not_archived.csv').stat().st_size} B",
            "sha256": sha256_file(directory / "not_archived.csv"),
        })
    distribution.append({
        "@type": "cr:FileSet", "@id": "feeds", "name": "feeds",
        "description": "Unchanged GTFS and NeTEx feed files stored inside the ZIP shards.",
        "containedIn": [{"@id": sh} for sh in sorted({r["shard_file"] for r in rows})],
        "encodingFormat": "application/zip", "includes": "*.zip",
    })
    fields = []
    for name, _, cr_type, description, _ in CATALOG_FIELDS:
        fields.append({
            "@type": "cr:Field", "@id": f"catalog/{name}", "name": name, "description": description,
            "dataType": cr_type,
            # Only catalog.csv is referenced, so loading the record set never downloads a shard
            "source": {"fileObject": {"@id": "catalog.csv"}, "extract": {"column": name}},
        })
    cite = _citation_text(prov, ids)
    doc = {
        "@context": context,
        "@type": "sc:Dataset",
        "conformsTo": "http://mlcommons.org/croissant/1.1",
        "name": f"transitous-gtfs-netex-archive-{prov['variant']}-{prov['snapshot_date']}",
        "alternateName": _title(prov),
        "description": (f"{s['feeds']} public transport timetable feeds ({s['gtfs']} GTFS, {s['netex']} NeTEx) "
                        f"from {s['countries']} countries, captured from Transitous on {prov['snapshot_date']}. "
                        f"{prov['variant_description']}"),
        "url": ids.get("record_url") or REPO_URL,
        # Croissant expects MAJOR.MINOR.PATCH; the snapshot date written as such
        # (2026-03-02 -> 2026.3.2). The Zenodo version is the ISO date itself.
        "version": ".".join(str(int(x)) for x in prov["snapshot_date"].split("-")),
        "datePublished": ids.get("publication_date") or prov["archived_at"][:10],
        "temporalCoverage": prov["snapshot_date"],
        # Mixed rights, so the licence is the per-feed attribution file, not CC0 or MIT
        "license": _file_url(ids, "01_LICENSE.md") if ids.get("record_url") else f"{REPO_URL}#licences",
        "conditionsOfAccess": ("Mixed rights apply to this version. Each feed keeps the licence stated by its publisher "
                               "(listed in catalog.csv columns license_spdx, license_url, attribution_text, and "
                               "file_licenses, and in 01_LICENSE.md). Some feeds state no licence. "
                               "The catalog, documentation, and metadata files use CC0-1.0. "
                               "The download scripts use MIT."),
        "inLanguage": "en",
        "keywords": ["public transport", "GTFS", "NeTEx", "timetables", "transit", "Transitous", "archive"],
        "creator": [{"@type": "sc:Organization", "name": "Transitous contributors", "url": "https://transitous.org"},
                    {"@type": "sc:Person", "name": "Egor Kotov", "givenName": "Egor", "familyName": "Kotov",
                        "@id": f"https://orcid.org/{CURATOR['orcid']}",
                        "affiliation": {"@type": "sc:Organization", "name": CURATOR["affiliation"],
                                        "@id": f"https://ror.org/{CURATOR['ror']}"}}],
        "publisher": {"@type": "sc:Organization", "name": "Zenodo", "url": "https://zenodo.org"},
        "isBasedOn": [prov["source_url"], "https://transitous.org"],
        "citeAs": cite,
        "distribution": distribution,
        "recordSet": [{
            "@type": "cr:RecordSet", "@id": "catalog", "name": "catalog",
            "description": "One row per feed file in this version.",
            "key": {"@id": "catalog/archive_filename"},
            "field": fields,
        }] + ([{
            "@type": "cr:RecordSet", "@id": "not_archived", "name": "not_archived",
            "description": "One row per file on the source server that this version leaves out.",
            "key": {"@id": "not_archived/archive_filename"},
            "field": [{"@type": "cr:Field", "@id": f"not_archived/{n}", "name": n, "description": d, "dataType": t,
                       "source": {"fileObject": {"@id": "not_archived.csv"}, "extract": {"column": n}}}
                      for n, _, t, d in not_archived_fields()],
        }] if (directory / "not_archived.csv").exists() else []),
    }
    if s["bbox"]:
        w, so, e, n = s["bbox"]
        doc["spatialCoverage"] = {"@type": "sc:Place", "name": "Worldwide (public transport feeds collected by Transitous)",
                                  "geo": {"@type": "sc:GeoShape", "box": f"{so} {w} {n} {e}"}}
    if ids.get("doi"):
        doc["@id"] = f"https://doi.org/{ids['doi']}"
        doc["identifier"] = f"https://doi.org/{ids['doi']}"
        doc["sameAs"] = ids["record_url"]
    (directory / "croissant.json").write_text(json.dumps(doc, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")


# ---------------------------------------------------------------- citation

def _citation_text(prov: Dict, ids: Dict) -> str:
    doi = f" https://doi.org/{ids['doi']}" if ids.get("doi") else ""
    return (f"Transitous contributors, & {CURATOR['family']}, {CURATOR['given'][0]}. "
            f"({prov['snapshot_date'][:4]}). {_title(prov)} [Data set]. Zenodo.{doi}")


def write_citation(directory: Path, prov: Dict, ids: Optional[Dict] = None) -> None:
    ids = _ids(ids)
    s = _summary(prov, read_catalog(directory / "catalog.csv"))
    lines = [
        "cff-version: 1.2.0",
        "message: >-",
        "  Cite this Zenodo record when you use the archive. Also credit the publishers of the",
        "  individual feeds that you use, as listed in 01_LICENSE.md. The Transitous project",
        "  (https://transitous.org) collected the feeds. Egor Kotov built this archive.",
        "  Neither Transitous nor the feed publishers reviewed this archive.",
        "type: dataset",
        f'title: "{_title(prov)}"',
        "authors:",
        '  - name: "Transitous contributors"',
        '    website: "https://transitous.org"',
        f'  - family-names: "{CURATOR["family"]}"',
        f'    given-names: "{CURATOR["given"]}"',
        f'    orcid: "https://orcid.org/{CURATOR["orcid"]}"',
        f'    affiliation: "{CURATOR["affiliation"]}"',
        "contact:",
        f'  - family-names: "{CURATOR["family"]}"',
        f'    given-names: "{CURATOR["given"]}"',
        f'    orcid: "https://orcid.org/{CURATOR["orcid"]}"',
        f'    affiliation: "{CURATOR["affiliation"]}"',
        f'version: "{prov["snapshot_date"]}"',
        "abstract: >-",
        f"  This version holds {s['feeds']} public transport timetable feeds ({s['gtfs']} GTFS,",
        f"  {s['netex']} NeTEx) from {s['countries']} countries, captured from Transitous",
        f"  (https://transitous.org) on {prov['snapshot_date']} ({VARIANT_TITLES[prov['variant']]}).",
        "  Each feed file sits unchanged inside an uncompressed ZIP shard. The file catalog.csv",
        "  records the shard, byte range, SHA-256 checksum, licence, and service period for each",
        "  feed. Each feed keeps its publisher's licence (listed in 01_LICENSE.md; some feeds state",
        "  no licence). The catalog and documentation use CC0-1.0. The download scripts use MIT.",
        "keywords:",
        *[f'  - "{k}"' for k in ("public transport", "GTFS", "NeTEx", "timetables", "Transitous", "archive")],
        f'repository-code: "{REPO_URL}"',
    ]
    if ids.get("doi"):
        lines += [
            f'doi: "{ids["doi"]}"',
            f'url: "{ids["record_url"]}"',
            f'date-released: "{ids.get("publication_date") or prov["archived_at"][:10]}"',
            # Mixed rights: the per-feed licence file, not one SPDX licence
            f'license-url: "{_file_url(ids, "01_LICENSE.md")}"',
            "identifiers:",
            "  - type: doi",
            f'    value: "{ids["concept_doi"]}"',
            "    description: Concept DOI that resolves to all versions of this record.",
        ]
    (directory / "CITATION.cff").write_text("\n".join(lines) + "\n", encoding="utf-8")


# ---------------------------------------------------------------- README

def write_readme(directory: Path, prov: Dict, ids: Optional[Dict] = None) -> None:
    from jinja2 import Environment, FileSystemLoader
    ids = _ids(ids)
    rows = read_catalog(directory / "catalog.csv")
    env = Environment(loader=FileSystemLoader(Path(__file__).parent.parent / "templates"),
                      keep_trailing_newline=True)
    files = _files(directory) + [n for n in ("croissant.json", "CITATION.cff", "sha256sums.txt", "00_README.md")
                                 if not (directory / n).exists()]
    text = env.get_template("README.md.jinja2").render(
        p=prov, ids=ids, s=_summary(prov, rows), title=_title(prov),
        files=[(f, FILE_DESCRIPTIONS.get(f, "Uncompressed ZIP shard containing unchanged feed files (see catalog.csv for byte ranges).")
                if not f.startswith("feeds_") else "Uncompressed ZIP shard containing unchanged feed files (see catalog.csv for byte ranges).")
               for f in sorted(set(files))],
        client=CLIENT_FILE, cite=_citation_text(prov, ids), repo_url=REPO_URL,
    )
    (directory / "00_README.md").write_text(text, encoding="utf-8")


# ---------------------------------------------------------------- client

def write_client(directory: Path, ids: Optional[Dict] = None) -> None:
    """Copy the download client and scripts, with this record's IDs filled in."""
    ids = _ids(ids)
    src = Path(__file__).parent
    for name in (CLIENT_FILE, "download_all.sh"):
        text = (src / name).read_text(encoding="utf-8")
        if ids.get("record_id"):
            text = re.sub(r'(RECORD_ID\s*=\s*)"[^"]*"', rf'\g<1>"{ids["record_id"]}"', text, count=1)
            text = re.sub(r'(CONCEPT_ID\s*=\s*)"[^"]*"', rf'\g<1>"{ids["concept_id"]}"', text, count=1)
            text = re.sub(r'(ZENODO_URL\s*=\s*)"[^"]*"', rf'\g<1>"{ids["base_url"]}"', text, count=1)
        (directory / name).write_text(text, encoding="utf-8", newline="\n")
        if name.endswith(".sh"):
            (directory / name).chmod(0o755)


# ---------------------------------------------------------------- all

def write_sha256sums(directory: Path) -> None:
    lines = [f"{sha256_file(directory / n)}  {n}" for n in _files(directory) if n != "sha256sums.txt"]
    (directory / "sha256sums.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_all(directory: Path, prov: Dict, ids: Optional[Dict] = None) -> None:
    """Write every metadata file; order matters (README lists the others)."""
    directory = Path(directory)
    write_client(directory, ids)
    write_datapackage(directory, prov, ids)
    write_croissant(directory, prov, ids)
    write_citation(directory, prov, ids)
    write_readme(directory, prov, ids)
    write_sha256sums(directory)


def read_provenance(directory: Path) -> Dict:
    return json.loads((Path(directory) / "datapackage.json").read_text(encoding="utf-8"))["transitous_snapshot"]


def stamp(directory: Path, ids: Dict) -> None:
    """Rewrite all metadata with the record's reserved DOI and IDs (before upload)."""
    write_all(directory, read_provenance(directory), ids)


def identifiers(base_url: str, record_id: str, concept_id: str, doi: str) -> Dict:
    """Identifier set for stamp(); base_url is https://zenodo.org or the sandbox."""
    prefix = doi.split("/", 1)[0]
    return {
        "base_url": base_url,
        "record_id": str(record_id),
        "concept_id": str(concept_id),
        "doi": doi,
        "concept_doi": f"{prefix}/zenodo.{concept_id}",
        "record_url": f"{base_url}/records/{record_id}",
        "publication_date": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
    }
