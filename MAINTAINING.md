# Maintaining the Transitous GTFS and NeTEx Archive

This guide is for people who build and upload archive versions. To use the archived feeds, see [README.md](README.md).

## Sources

The processed record reads `https://api.transitous.org/gtfs/`. The unprocessed record reads `https://api.transitous.org/source-data/raw/`. The 2026 backfill reads the weekly mirror at <https://mirror.traines.eu/transitous-gtfs/> ([transitous#1617](https://github.com/public-transport/transitous/issues/1617)). The mirror holds processed feeds before `2026-10-07` and unprocessed source feeds from `2026-10-07` onward. After the backfill, a monthly GitHub Actions workflow archives both live sources.

## Running the archiver

Install [uv](https://github.com/astral-sh/uv) and then run `uv sync` to install the Python dependencies.

```sh
# Build one version into a new, empty directory (never reuse a directory)
uv run python -m src.archive -o build/processed               # live processed feeds
uv run python -m src.archive -o build/raw --live-raw          # live unprocessed source feeds
uv run python -m src.archive -o build/2026-01-19 --mirror-snapshot 2026-01-19   # mirror, processed

# Raw mirror snapshots have no license.json: pass the matching copy and its origin
uv run python -m src.archive -o build/2026-11-30 --mirror-snapshot 2026-11-30 \
  --license-json provenance/license-api-gtfs-20261130.json \
  --license-origin "https://api.transitous.org/gtfs/license.json (Last-Modified Mon, 30 Nov 2026 03:08:48 GMT)"

# Build a small test slice (marked as partial; production Zenodo uploads reject it)
uv run python -m src.archive -o build/md --country MD

# Upload a version (reads ZENODO_TOKEN from .env or the environment)
uv run python -m src.zenodo_upload build/md --sandbox --new-record --publish
uv run python -m src.zenodo_upload build/processed --publish        # uses ZENODO_CONCEPT_ID_PROCESSED
uv run python -m src.zenodo_upload --discard-draft RECORD_ID        # delete a draft after an interrupted upload
uv run python -m src.zenodo_upload --add-variant-link RECORD_ID COMPANION_DOI   # link a first version to the other record
uv run python -m src.zenodo_upload --add-description-note RECORD_ID provenance/caveats/FILE.html --dry-run   # caveat for a published version (drop --dry-run to apply)
uv run python -m src.zenodo_upload --add-description-note RECORD_ID provenance/caveats/FILE.html --replaces provenance/caveats/superseded/OLD_FILE.html --dry-run   # correct an earlier caveat
```

Each version records the newest [Transitous](https://github.com/public-transport/transitous) commit on its capture date in `datapackage.json` (`transitous_snapshot.software`) and `00_README.md`. Each processed version also records the newest [gtfsclean](https://github.com/public-transport/gtfsclean) commit on its capture date. Transitous does not publish which build processed each feed, so these commits give the latest software state that Transitous could have used rather than proof of the exact commit.

For a dated mirror snapshot, the capture time is the time of the snapshot folder in the mirror's parent listing, if that time falls on the snapshot day. Otherwise it is the end of the snapshot day (UTC). The build stops if the mirror listing cannot be read, so a network error cannot silently select a later commit.

### Feed status and left-out files

The archiver reads `feeds/*.json` at the Transitous commit of the capture time. It resolves Mobility Database and Transitland sources as Transitous does: a Mobility Database source gives a timetable file if its `data_type` in the catalogue (`feeds_v2.csv`, current version only) is `gtfs`; a Transitland source does if its Atlas entry has a `static_current` or `static_historic` URL, using the newest Atlas commit before the capture time (Transitous CI checks out the Atlas submodule with `--remote`). Realtime, bike-share and `url` sources produce no file. If a registry cannot be read, or an ID is missing from it, the status is unknown and the file is kept. The kinds of all referenced IDs, the Atlas commit and the SHA-256 of the catalogue are stored in `transitous_snapshot.feed_list.registry`, so the classification can be replayed. This gives the `catalog.csv` columns `transitous_status`, `skip_reason`, `source_type` and `registry_id`, and the record `transitous_snapshot.feed_list` in `datapackage.json`.

A file is left out of the version and listed in `not_archived.csv` only when its source is skipped or not in the feed list, it was unused in the same way (absent, or every entry skipped or without a timetable) at the newest Transitous commit seven days before the capture (`FEED_LIST_WINDOW`, `transitous_snapshot.feed_list_before`; edits such as a new skip reason or URL do not count), the snapshot's `license.json` does not list it (by file name, also for entries without a source URL), and the MOTIS `config.yml` of the source (for `--live-raw`, of the processed API; raw mirror snapshots have none) does not name it in `timetable.datasets` (`transitous_snapshot.motis_config`). An active `url` source with spec `gtfs` or `netex` (the default) counts as using the file: Transitous does not download it, but its MOTIS configuration imports the existing ZIP, and the licence list omits it. The seven days cover the daily router update, which can serve the previous day's import, so a recently skipped source is kept. A source that is re-enabled and skipped again within the window, or a registry entry whose kind changes within it (registry kinds are those at the capture time), is not detected. This rule is applied only when the licence list is not newer than the capture time and at most two days older (`MAX_LICENSE_AGE`). The licence time (`transitous_snapshot.license_time`) comes from the `(Last-Modified …)` note of `--license-origin` (for a copy, only from it), else from the `Last-Modified` header of the response that returned the licence list (never from the directory listing, which may describe another copy). Otherwise every file is kept and `transitous_snapshot.exclusion` gives the reason. An empty or wrong-shaped licence list stops the build. Files of a region whose JSON file does not parse get an empty status and are kept. The build stops if the feed list (at the capture or seven days earlier) or a registry cannot be read (set `GITHUB_TOKEN` to avoid GitHub's limit of 60 anonymous requests per hour); `--allow-missing-feed-status` builds anyway and keeps every file; `transitous_snapshot.exclusion` gives the reason, and `transitous_status` is empty where the status is unknown (`source_type` and `registry_id` stay filled when the feed list itself was read). Raw mirror snapshots from 2026-10-12 to 2026-11-23 have no `license.json`; building them with a copy from another day keeps every file unless that copy was written in the two days before the capture time.

### Upload safety rules

`src/zenodo_upload.py` enforces these rules before creating or publishing a draft:

- Production Zenodo rejects partial test builds (`--country`, `--shard`, or `--limit`).
- Uploads stop if no concept ID is provided, unless you pass `--new-record` for the first version of a record.
- The concept ID must match the build's variant (`processed` or `raw`).
- The snapshot date must be newer than the record's newest published version. Zenodo marks the last-created version as latest, so run backfills from oldest snapshot to newest.
- The uploader sends only files listed in `sha256sums.txt` (plus `sha256sums.txt` itself). Any extra or missing file stops the upload.
- A failed upload discards its draft so that an open draft does not block the next version. In GitHub Actions, a cleanup step discards the draft after a cancelled or timed-out job. If cleanup fails, run `--discard-draft`.
- After a discarded new-version draft, Zenodo returns HTTP 410 on the concept ID and concept DOI landing page until the next version is published (reproduced on the Zenodo sandbox in December 2026). Both the uploader and `transitous_archive.py` fall back to Zenodo search to find the newest published version. Publish the retry soon to restore the concept endpoint.

### GitHub Actions

The workflow `.github/workflows/archive.yml` builds one version, verifies every catalogued byte range, validates the metadata with `tests/validate_metadata.sh`, and optionally uploads to Zenodo. Workflow inputs: `source` (`live-processed`, `live-raw`, or `mirror`), `mirror_snapshot`, `license_json_url`, `license_origin`, `country`, `upload`, `publish`, and `new_record`.

- **Backfill order:** Start one manual run per snapshot, oldest first. Wait for each run to finish before starting the next because GitHub Actions keeps only one waiting run in the concurrency group. Publish the first unprocessed version before running the processed backfill, and set `ZENODO_CONCEPT_DOI_RAW` so that every processed version links to the unprocessed record. After the processed record exists, add its concept DOI to that first unprocessed version with `--add-variant-link`. That command changes only the Zenodo metadata. It does not change published files such as `00_README.md`. Zenodo lets the owner replace files for 30 days after publication; after that, only Zenodo support can change them.
- **Monthly schedule:** Runs on the 2nd of each month for both live sources when the repository variable `ENABLE_SCHEDULE` is set to `true`.
- **Published version log:** The workflow appends each published production version to `published_versions.csv`. This commit records published DOIs and keeps repository activity fresh so GitHub does not disable the schedule after 60 days.
- **Secrets and variables:** Set secret `ZENODO_TOKEN`. Set variables `ZENODO_SANDBOX` (`true` targets `sandbox.zenodo.org`), `ZENODO_CONCEPT_ID_PROCESSED`, `ZENODO_CONCEPT_ID_RAW`, `ZENODO_CONCEPT_DOI_PROCESSED`, `ZENODO_CONCEPT_DOI_RAW`, and `ENABLE_SCHEDULE`.

## Code

| File | Purpose |
|---|---|
| `src/archive.py` | Builds one version: lists feeds, downloads files with resumable `If-Range` requests, writes shards, and records byte ranges. |
| `src/feedstats.py` | Reads service dates, table row counts, and stop bounding boxes from GTFS feeds. |
| `src/metadata.py` | Writes `catalog.csv`, `not_archived.csv`, `00_README.md`, `datapackage.json`, `croissant.json`, `CITATION.cff`, and `sha256sums.txt`, and stamps DOIs before upload. |
| `src/zenodo_upload.py` | Uploads one version through the Zenodo (InvenioRDM) REST API with the safety checks above. |
| `src/discovery.py`, `src/audit.py` | Parses directory listings and the Transitous `license.json` list. |
| `src/transitous_archive.py`, `src/download_all.sh` | Download scripts shipped inside every version. |
| `zenodo_metadata.yaml` | Zenodo record metadata (title, rights, subjects, description, and method). |
| `provenance/` | Archived copies of `license.json` for raw mirror snapshots that do not include one. |

## Tests

- Run `uv run pytest tests` to test byte offsets (including ZIP64), download resume and changed-file handling, GTFS statistics, client filters, upload safety guards, and URL key redaction.
- Run `sh tests/validate_metadata.sh` inside a built version directory to validate `datapackage.json` (Data Package v2 schema and Frictionless), `croissant.json` (Croissant 1.1 validate and load), and `CITATION.cff`.
- Run `sh tests/sandbox_e2e.sh WORK_DIR` (requires a sandbox `ZENODO_TOKEN` in `.env`) to publish small test versions to `sandbox.zenodo.org` and check version ordering, date selection, range downloads, `download_all.sh`, and DOI stamping.
- GitHub Actions CI (`.github/workflows/ci.yml`) runs unit tests and tests the download scripts on Linux against a sandbox record. The workflow `.github/workflows/ci-windows.yml` tests `src/transitous_archive.py` on Windows when that file changes.

