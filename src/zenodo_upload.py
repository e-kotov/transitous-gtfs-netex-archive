#!/usr/bin/env python3
"""
Upload one archive version to Zenodo through the InvenioRDM REST API.

Order of operations, so that every file names its own DOI:
1. create a draft (a new version of the variant's record, or a new record);
2. reserve the DOI;
3. stamp README, CITATION.cff, datapackage.json, croissant.json and the
   download scripts with the DOI and record IDs, regenerate sha256sums.txt;
4. upload all files and check Zenodo's MD5 for each;
5. set the metadata (zenodo_metadata.yaml + this version's provenance);
6. publish only with --publish.

API: https://inveniordm.docs.cern.ch/reference/rest_api_drafts_records/
"""

import argparse
import copy
import hashlib
import html
import json
import os
import re
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Optional

import requests
import yaml

from . import metadata

PRODUCTION = "https://zenodo.org"
SANDBOX = "https://sandbox.zenodo.org"
METADATA_FILE = Path(__file__).parent.parent / "zenodo_metadata.yaml"


class Zenodo:
    def __init__(self, base: str, token: str):
        self.base = base
        self.s = requests.Session()
        self.s.headers.update({"Accept": "application/vnd.inveniordm.v1+json"})
        if token:   # without one, only public reads work (used by dry runs)
            self.s.headers["Authorization"] = f"Bearer {token}"

    def _call(self, method: str, path: str, retries: int = 5, **kw) -> Dict:
        """One API call. GET, PUT and DELETE are retried on 429, 5xx and network
        errors; POST is not, because a lost response could create a second draft."""
        timeout = kw.pop("timeout", 120)
        if method != "GET" and method != "PUT" and method != "DELETE":
            retries = 1
        for attempt in range(retries):
            try:
                r = self.s.request(method, f"{self.base}/api{path}", timeout=timeout, **kw)
            except requests.RequestException as e:
                if attempt == retries - 1:
                    raise RuntimeError(f"{method} {path}: {e}")
            else:
                if r.status_code < 400:
                    return r.json() if r.content else {}
                if r.status_code not in (429, 500, 502, 503, 504) or attempt == retries - 1:
                    raise RuntimeError(f"{method} {path}: HTTP {r.status_code}: {r.text[:500]}")
            time.sleep(min(15 * 2 ** attempt, 300))
        raise AssertionError("unreachable")

    def latest(self, concept_id: str) -> Dict:
        """Latest published version of the record.

        Zenodo answers 410 on the concept ID after a new-version draft has been
        discarded, until the next version is published (reproduced on the
        sandbox, December 2026). Search still lists the published versions.
        """
        try:
            return self._call("GET", f"/records/{concept_id}/versions/latest")
        except RuntimeError as e:
            if "HTTP 410" not in str(e):
                raise
            res = self._call("GET", "/records", params={"q": f"parent.id:{concept_id}", "allversions": "true",
                                                        "sort": "newest", "size": 1})
            if not res["hits"]["hits"]:
                raise
            print(f"Concept {concept_id} answers 410 (a discarded draft); using the newest published version")
            return res["hits"]["hits"][0]

    def new_record(self) -> Dict:
        return self._call("POST", "/records", json={
            "metadata": {"title": "draft", "resource_type": {"id": "dataset"},
                         "publication_date": today(), "creators": [{"person_or_org": {
                             "type": "organizational", "name": "Transitous contributors"}}]},
            "files": {"enabled": True}, "access": {"record": "public", "files": "public"},
        })

    def new_version(self, concept_id: str) -> Dict:
        latest = self.latest(concept_id)
        try:
            return self._call("POST", f"/records/{latest['id']}/versions")
        except RuntimeError as e:
            raise RuntimeError(f"{e}\nIs a previous version still an unpublished draft? Publish it on "
                               "Zenodo, or discard it with --discard-draft RECORD_ID; versions must be "
                               "created one at a time.")

    def versions(self, concept_id: str) -> list:
        """Version strings of all published versions of the record.

        The version list comes from the search index, which can lag a fresh
        publication; the latest record is read directly and always included.
        """
        latest = self.latest(concept_id)
        out, page = [latest["metadata"].get("version", "")], 1
        while True:
            res = self._call("GET", f"/records/{latest['id']}/versions", params={"size": 100, "page": page})
            out += [h["metadata"].get("version", "") for h in res["hits"]["hits"]]
            if len(out) - 1 >= res["hits"]["total"] or not res["hits"]["hits"]:
                return out
            page += 1

    def discard(self, rid: str) -> bool:
        """Delete an unpublished draft; report, never raise, so the original error stays visible."""
        try:
            self._call("DELETE", f"/records/{rid}/draft")
            print(f"Discarded draft {rid}", flush=True)
            return True
        except RuntimeError as e:
            print(f"Could not discard draft {rid} ({e}). Discard it on Zenodo or run "
                  f"zenodo_upload --discard-draft {rid} before the next upload.", flush=True)
            return False

    def is_published(self, rid: str) -> bool:
        try:
            self._call("GET", f"/records/{rid}", retries=3)
            return True
        except RuntimeError:
            return False

    def add_variant_link(self, rid: str, doi: str) -> bool:
        """Add an isVariantFormOf link to a published record, in place (no new version).

        For the first version of a record, published before the companion record
        existed. Only the metadata changes; the files, including 00_README.md, cannot.
        Returns False if the link is already there.
        """
        rec = self._call("GET", f"/records/{rid}")
        if any(x.get("identifier") == doi for x in rec["metadata"].get("related_identifiers", [])):
            print(f"Record {rid} already links to {doi}")
            return False
        draft = self._call("POST", f"/records/{rid}/draft")   # edit draft of the published record
        try:
            meta = draft["metadata"]
            meta.setdefault("related_identifiers", []).append(
                {"identifier": doi, "scheme": "doi", "relation_type": {"id": "isvariantformof"},
                 "resource_type": {"id": "dataset"}})
            self._call("PUT", f"/records/{rid}/draft", json={
                "metadata": meta, "files": {"enabled": True}, "access": draft["access"],
                "pids": draft.get("pids", {})})
            self.publish(rid)
        except BaseException:
            self.discard(rid)   # drops only the unpublished edit; the published record stays
            raise
        print(f"Record {rid} now links to {doi}")
        return True

    def add_description_note(self, rid: str, note: str, dry_run: bool = False,
                             replaces: Optional[str] = None) -> bool:
        """Put a note at the start of a published record's description, in place.

        Only the description changes: no new version, and the files (00_README.md
        included) stay as published. Returns False if the description already
        contains the note. With dry_run, prints the description before and after
        and changes nothing (one GET request).

        With replaces, the note takes the place of that earlier note. The
        description must start with exactly that text, and hold it only once.
        Returns False if the note is already in that place. Neither note may
        begin with the other: only then is it always clear which one is there,
        so that a repeated run changes nothing.

        It refuses to start if an edit draft of the record already exists (it
        would publish or discard it), and it discards its own draft without
        publishing if Zenodo reports errors for the update or changes any
        metadata other than the description. It cannot see an edit that someone
        saves on Zenodo while it runs, so nobody else may edit the record then.
        """
        rec = self._call("GET", f"/records/{rid}")
        old = rec["metadata"].get("description", "")
        note = note.strip()
        replaces = replaces.strip() if replaces is not None else None
        if replaces is None:
            done = note in old
        else:
            if not note or not replaces or note.startswith(replaces) or replaces.startswith(note):
                raise RuntimeError("the note and the one it replaces must both have text, and neither may begin "
                                   "with the other (nothing was changed)")
            done = old.startswith(note)
        if done and not (replaces and replaces in old[len(note):]):
            print(f"Record {rid} already has this note; nothing to change.")
            return False
        if replaces is None:
            new = note + "\n" + old
        else:
            if done or not old.startswith(replaces) or old.count(replaces) != 1 or note in old:
                raise RuntimeError(f"the description of record {rid} does not start with the note to replace, "
                                   "or holds one of the two notes a second time (nothing was changed)")
            new = note + old[len(replaces):]
        if dry_run:
            print(f"Dry run: record {rid} ({rec['metadata'].get('title', '')})")
            print("--- description now ---\n" + old)
            print("--- description after ---\n" + new)
            print("--- end; nothing was changed ---")
            return True
        if self._existing_draft(rid) is not None:   # it may hold changes to files or access, not only metadata
            raise RuntimeError(f"record {rid} already has an edit draft; publish or discard it on Zenodo first "
                               "(nothing was changed)")
        draft = self._call("POST", f"/records/{rid}/draft")   # edit draft of the published record
        try:
            original = draft["metadata"]
            if original.get("description", "") != old:
                raise RuntimeError("the description changed between reading and editing; nothing was published")
            meta = _for_update(dict(original, description=new))
            saved = self._call("PUT", f"/records/{rid}/draft", json={
                "metadata": meta, "files": {"enabled": True}, "access": draft["access"],
                "pids": draft.get("pids", {})})
            if saved.get("errors"):
                raise RuntimeError(f"Zenodo reported errors for the update, nothing was published: {saved['errors']}")
            changed = _changed_fields(original, saved.get("metadata", {}), ignore=("description",))
            if changed or saved.get("metadata", {}).get("description") != new:
                raise RuntimeError("Zenodo saved other metadata than requested (fields: "
                                   f"{', '.join(changed) or 'description'}); nothing was published")
            self.publish(rid)
        except BaseException:
            self.discard(rid)   # drops only the unpublished edit; the published record stays
            raise
        after = self._call("GET", f"/records/{rid}")
        changed = _changed_fields(rec["metadata"], after["metadata"], ignore=("description",))
        if changed:
            raise RuntimeError(f"record {rid} was published with the note, but these fields changed too: "
                               f"{', '.join(changed)}; check the record on Zenodo")
        print(f"Record {rid}: note added to the description")
        return True

    def _existing_draft(self, rid: str) -> Optional[Dict]:
        """The record's edit draft if one exists (HTTP 404 means none)."""
        try:
            return self._call("GET", f"/records/{rid}/draft", retries=3)
        except RuntimeError as e:
            if "HTTP 404" in str(e):
                return None
            raise

    def reserve_doi(self, rid: str) -> Dict:
        return self._call("POST", f"/records/{rid}/draft/pids/doi")

    def upload(self, rid: str, path: Path) -> None:
        key = path.name
        self._call("POST", f"/records/{rid}/draft/files", json=[{"key": key}])
        for attempt in range(3):      # the file is reopened, so a retry sends it whole again
            try:
                with open(path, "rb") as f:
                    self._call("PUT", f"/records/{rid}/draft/files/{key}/content", data=f, retries=1,
                               headers={"Content-Type": "application/octet-stream"}, timeout=6 * 3600)
                break
            except RuntimeError as e:
                if attempt == 2:
                    raise
                print(f"  {key}: upload attempt {attempt + 1} failed ({e}); retrying")
                time.sleep(60 * (attempt + 1))
        done = self._call("POST", f"/records/{rid}/draft/files/{key}/commit")
        local = "md5:" + md5_file(path)
        if done.get("checksum") != local:
            raise RuntimeError(f"{key}: Zenodo checksum {done.get('checksum')} != local {local}")

    def set_metadata(self, rid: str, draft: Dict, meta: Dict) -> Dict:
        body = {"metadata": meta, "files": {"enabled": True},
                "access": {"record": "public", "files": "public"}, "pids": draft.get("pids", {})}
        return self._call("PUT", f"/records/{rid}/draft", json=body)

    def publish(self, rid: str) -> Dict:
        return self._call("POST", f"/records/{rid}/draft/actions/publish", timeout=600)


def _for_update(meta: Dict) -> Dict:
    """Draft metadata in the form Zenodo accepts back.

    Zenodo returns an affiliation from its vocabulary with the vocabulary's
    `identifiers` (ROR, GRID, ISNI) filled in, and rejects that key on update
    ("Unknown field"), which would drop the creators or contributors. The `id`
    alone selects the same entry, and Zenodo fills the rest in again.
    """
    out = dict(meta)
    for role in ("creators", "contributors"):
        if role in out:
            out[role] = [dict(p, affiliations=[{k: v for k, v in a.items() if k != "identifiers"}
                                               for a in p["affiliations"]])
                         if p.get("affiliations") else p for p in out[role]]
    return out


def _changed_fields(before: Dict, after: Dict, ignore=()) -> list:
    """Top-level metadata fields whose values differ, except those in `ignore`."""
    return sorted(k for k in set(before) | set(after) if k not in ignore and before.get(k) != after.get(k))


def today() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def md5_file(path: Path) -> str:
    h = hashlib.md5()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def build_metadata(prov: Dict, summary: Dict, companion_doi: Optional[str] = None,
                   publication_date: Optional[str] = None) -> Dict:
    """Record metadata from zenodo_metadata.yaml plus this version's provenance."""
    cfg = yaml.safe_load(METADATA_FILE.read_text(encoding="utf-8"))
    variant = cfg["variants"][prov["variant"]]
    version = prov["snapshot_date"]
    this_version = (
        f"<h3>This version</h3><p>The archiver captured the feeds on {html.escape(version)} from "
        f"<code>{html.escape(prov['source_url'])}</code>. "
        f"The file <code>license.json</code> is an unchanged copy of "
        f"<code>{html.escape(prov['license_source'])}</code>. "
        f"{summary['unlisted']} files do not appear in <code>license.json</code>, and "
        f"{summary['no_license']} feeds state no licence. "
        + (f"{prov['files_not_archived']} files that Transitous did not use on the capture date are left out "
           "and listed in <code>not_archived.csv</code>. " if prov.get("files_not_archived") else "")
        + (f"No files are left out, because {html.escape((prov.get('exclusion') or {}).get('reason', ''))}. "
           if (prov.get("exclusion") or {}).get("applied") is False else "")
        + f"Read <code>00_README.md</code> for provenance, caveats, and download commands.</p>"
    )
    scope = (f"This version contains {summary['feeds']:,} timetable feeds ({summary['gtfs']:,} GTFS, "
             f"{summary['netex']:,} NeTEx) from {summary['countries']} countries, captured on "
             f"{html.escape(version)}.")
    sw = prov.get("software") or {}
    states = [f"{name} <code>{sw[name]['commit'][:7]}</code> ({sw[name]['date'][:10]})"
              for name in ("transitous", "gtfsclean") if (sw.get(name) or {}).get("commit")]
    if states:
        this_version += (
            f"<p>Newest repository commit(s) on the capture date: {', '.join(states)}. "
            "Each commit is the newest one that Transitous could have used on that date. "
            "Transitous updates a feed only when a new upstream download arrives, so an earlier commit may "
            "apply to older feeds. "
            "See <code>transitous_snapshot.software</code> in <code>datapackage.json</code> for full commit "
            "details.</p>"
        )
    # Same wording as the README; the DOI is also in related_identifiers (isvariantformof).
    companion = (f'a separate Zenodo record, <a href="https://doi.org/{html.escape(companion_doi)}">'
                 f'{html.escape(companion_doi)}</a>' if companion_doi else
                 'a separate Zenodo record; search Zenodo for "Transitous GTFS and NeTEx Archive"')
    meta = {k: copy.deepcopy(cfg[k]) for k in
            ("resource_type", "publisher", "languages", "creators", "contributors", "rights", "subjects")}
    meta.update({
        "title": cfg["title"].format(variant_title=variant["title"], version=version),
        "publication_date": publication_date or today(),
        "version": version,
        "description": (variant["intro"].replace("{version_scope}", scope).replace("{companion_record}", companion)
                        + cfg["description"] + this_version),
        "additional_descriptions": [{"description": cfg["method"], "type": {"id": "methods"}}],
        "dates": [{"date": version, "type": {"id": "collected"},
                   "description": "Date when the archiver captured the feeds from Transitous."}],
        "locations": {"features": [{
            "place": "Worldwide",
            "description": (f"Feeds from {summary['countries']} countries ({summary['regions']} Transitous regions)"
                            + (". Stop bounding boxes span longitude {:.2f} to {:.2f} and latitude {:.2f} to {:.2f}"
                               " (WGS 84)".format(summary['bbox'][0], summary['bbox'][2], summary['bbox'][1],
                                                  summary['bbox'][3]) if summary["bbox"] else "") + "."),
        }]},
    })
    related = copy.deepcopy(cfg["related_identifiers"])
    related.insert(0, {"identifier": prov["source_url"], "scheme": "url",
                       "relation_type": {"id": "isderivedfrom"}, "resource_type": {"id": "dataset"}})
    if companion_doi:
        related.append({"identifier": companion_doi, "scheme": "doi",
                        "relation_type": {"id": "isvariantformof"}, "resource_type": {"id": "dataset"}})
    if summary["bbox"]:
        w, so, e, n = summary["bbox"]
        meta["locations"]["features"][0]["geometry"] = {
            "type": "Polygon", "coordinates": [[[w, so], [e, so], [e, n], [w, n], [w, so]]]}
    meta["related_identifiers"] = related
    return meta


def check_companion_doi(doi: str, base: str) -> None:
    """The companion DOI is frozen into 00_README.md, so it is checked before any draft exists:
    a bare Zenodo DOI with the prefix of the target (a sandbox DOI left in a variable after the
    switch to production would otherwise end up in every published version)."""
    prefix = "10.5072" if base == SANDBOX else "10.5281"
    if not re.fullmatch(rf"{re.escape(prefix)}/zenodo\.\d+", doi or ""):
        raise RuntimeError(f"Companion DOI {doi!r} is not a bare {prefix}/zenodo.N DOI for {base}; "
                           "check ZENODO_CONCEPT_DOI_PROCESSED / _RAW.")


def upload_directory(directory: Path, base: str, token: str, concept_id: Optional[str],
                     publish: bool = False, companion_doi: Optional[str] = None,
                     new_record: bool = False, allow_older: bool = False,
                     draft_file: Optional[Path] = None, stamped_check: Optional[Path] = None) -> Dict:
    """Upload one version. `draft_file` holds the ID of the draft while it is
    open, so a step that runs after a cancelled or killed job can discard it."""
    directory = Path(directory)
    prov = metadata.read_provenance(directory)
    zen = Zenodo(base, token)

    # Irreversible mistakes are refused here rather than noticed later
    if prov.get("scope", "complete") != "complete" and base == PRODUCTION:
        raise RuntimeError(f"This is a partial test build ({prov['scope']}); only complete builds go to "
                           "production Zenodo. Use the sandbox for tests.")
    files = upload_files(directory)
    if companion_doi:
        check_companion_doi(companion_doi, base)
    if not concept_id and not new_record:
        raise RuntimeError("No concept ID for this variant. Pass --new-record only to start a new record.")
    if concept_id and new_record:
        raise RuntimeError("--new-record given together with a concept ID.")
    if concept_id:
        cfg = yaml.safe_load(METADATA_FILE.read_text(encoding="utf-8"))
        expected = cfg["title"].split("{", 1)[0] + cfg["variants"][prov["variant"]]["title"] + " ("
        title = zen.latest(concept_id)["metadata"].get("title", "")
        if not title.startswith(expected):
            raise RuntimeError(f"Concept {concept_id} holds '{title}', not {prov['variant']} feeds; "
                               "check ZENODO_CONCEPT_ID_PROCESSED / _RAW.")
    if concept_id and not allow_older:
        existing = zen.versions(concept_id)
        newest = max(existing) if existing else ""
        if prov["snapshot_date"] <= newest:
            raise RuntimeError(f"Snapshot {prov['snapshot_date']} is not newer than the record's newest "
                               f"version {newest}; Zenodo would list it as latest. Upload oldest first.")

    draft = zen.new_version(concept_id) if concept_id else zen.new_record()
    rid = str(draft["id"])
    if draft_file:
        Path(draft_file).write_text(rid + "\n", encoding="utf-8")
    print(f"::notice::Zenodo draft {rid} created" if os.environ.get("GITHUB_ACTIONS") else f"Draft {rid} created",
          flush=True)

    def on_term(signum, frame):   # a cancelled or timed-out Actions job gets SIGTERM
        raise KeyboardInterrupt(f"signal {signum}")
    old_handler = signal.signal(signal.SIGTERM, on_term)
    try:
        result = _fill_draft(zen, directory, prov, draft, rid, base, concept_id, publish, companion_doi, files,
                             stamped_check)
    except BaseException:
        if publish and zen.is_published(rid):
            print(f"Publishing reported an error, but record {rid} is published; keeping it.")
            if draft_file:
                Path(draft_file).unlink(missing_ok=True)
            raise
        print(f"Upload failed; discarding draft {rid} so it does not block the next run", flush=True)
        if zen.discard(rid) and draft_file:
            Path(draft_file).unlink(missing_ok=True)
        raise
    finally:
        signal.signal(signal.SIGTERM, old_handler)
    if draft_file:   # published, or deliberately left as a draft for review
        Path(draft_file).unlink(missing_ok=True)
    return result


def upload_files(directory: Path) -> list:
    """The files of the version: everything in sha256sums.txt, plus that file.

    Any other file in the directory (a stale shard from an earlier build, a
    leftover from the other variant) stops the upload.
    """
    listed = set()
    for line in (directory / "sha256sums.txt").read_text(encoding="utf-8").splitlines():
        if line.strip():
            listed.add(line.split(None, 1)[1].strip())
    listed.add("sha256sums.txt")
    present = {p.name for p in directory.iterdir() if p.is_file() and not p.name.startswith(".")}
    shards = {r["shard_file"] for r in metadata.read_catalog(directory / "catalog.csv")}
    allowed = set(metadata.FILE_DESCRIPTIONS) | {"sha256sums.txt"} | shards
    unexpected = (present - listed) | (present - allowed)
    missing = (listed - present) | {s for s in shards if s not in present}
    if unexpected or missing:
        raise RuntimeError(f"File set does not match the build: unexpected {sorted(unexpected)}, "
                           f"missing {sorted(missing)}. Build into a fresh directory.")
    if len(present) > 100:
        raise RuntimeError(f"{len(present)} files; Zenodo allows 100 per record")
    return sorted(directory / n for n in present)


def _fill_draft(zen, directory, prov, draft, rid, base, concept_id, publish, companion_doi, files,
                stamped_check=None) -> Dict:
    print(f"Draft {rid} ({'new version of ' + concept_id if concept_id else 'new record'})")
    draft = zen.reserve_doi(rid)
    doi = draft["pids"]["doi"]["identifier"]
    ids = metadata.identifiers(base, rid, draft["parent"]["id"], doi)
    if companion_doi:
        ids["companion_doi"] = companion_doi
    print(f"Reserved DOI {doi}; concept {ids['concept_id']}")

    metadata.stamp(directory, ids)
    if sorted(upload_files(directory)) != files:
        raise RuntimeError("Stamping changed the file set")
    if stamped_check:   # the stamped files are the ones that become permanent; check them before upload
        r = subprocess.run(["sh", str(Path(stamped_check).resolve()), "--offline"], cwd=directory)
        if r.returncode:
            raise RuntimeError(f"Stamped metadata failed validation ({stamped_check}, exit {r.returncode})")
    for path in files:
        print(f"Uploading {path.name} ({path.stat().st_size / 1e6:.1f} MB)")
        zen.upload(rid, path)

    summary = metadata._summary(prov, metadata.read_catalog(directory / "catalog.csv"))
    zen.set_metadata(rid, draft, build_metadata(prov, summary, companion_doi, ids["publication_date"]))
    print("Metadata set")
    result = {"record_id": rid, "concept_id": ids["concept_id"], "doi": doi, "published": False}
    if publish:
        zen.publish(rid)
        result["published"] = True
        print(f"Published {base}/records/{rid}")
    else:
        print(f"Draft ready for review: {base}/uploads/{rid}")
    return result


def main():
    from dotenv import load_dotenv
    load_dotenv()
    ap = argparse.ArgumentParser(description="Upload one archive version to Zenodo.")
    ap.add_argument("directory", type=Path, nargs="?")
    ap.add_argument("--discard-draft", metavar="RECORD_ID",
                    help="Discard this unpublished draft without uploading (use after an interrupted upload).")
    ap.add_argument("--add-variant-link", nargs=2, metavar=("RECORD_ID", "COMPANION_DOI"),
                    help="Add the other record's concept DOI to a published version without creating a new "
                         "version (use for the first version of a record).")
    ap.add_argument("--add-description-note", nargs=2, metavar=("RECORD_ID", "NOTE_FILE"),
                    help="Put the HTML note in NOTE_FILE at the start of a published version's description, "
                         "without creating a new version (for problems found after publication).")
    ap.add_argument("--replaces", metavar="OLD_NOTE_FILE",
                    help="With --add-description-note: put the note in place of this earlier note.")
    ap.add_argument("--dry-run", action="store_true",
                    help="With --add-description-note: print the description before and after, change nothing.")
    ap.add_argument("--concept-id", help="Zenodo concept ID for the build's variant (default: ZENODO_CONCEPT_ID_<VARIANT>).")
    ap.add_argument("--sandbox", action="store_true",
                    default=os.environ.get("ZENODO_SANDBOX", "").lower() == "true",
                    help="Upload to sandbox.zenodo.org instead of production Zenodo.")
    ap.add_argument("--publish", action="store_true", help="Publish the draft after uploading all files (default: leave the draft unpublished).")
    ap.add_argument("--new-record", action="store_true",
                    help="Create a new Zenodo record (use only for the first version of a variant).")
    ap.add_argument("--allow-older", action="store_true", help=argparse.SUPPRESS)  # tests only
    ap.add_argument("--result-json", type=Path, help="Write the record ID, concept ID, and DOI to this JSON file.")
    ap.add_argument("--check-stamped", type=Path, metavar="SCRIPT",
                    help="Run this validation script with --offline on the stamped metadata before uploading.")
    ap.add_argument("--draft-file", type=Path,
                    help="Write the open draft ID to this file until the upload ends (for cleanup after cancellation).")
    args = ap.parse_args()
    if args.dry_run and not args.add_description_note:
        ap.error("--dry-run works only with --add-description-note; an upload has no dry run")
    if args.replaces is not None and not args.add_description_note:
        ap.error("--replaces works only with --add-description-note")

    token = os.environ.get("ZENODO_TOKEN")
    if not token and not (args.add_description_note and args.dry_run):   # a dry run reads only the public record
        sys.exit("Set ZENODO_TOKEN.")
    base = SANDBOX if args.sandbox else PRODUCTION
    print(f"Target: {base}", flush=True)
    if args.discard_draft:
        zen = Zenodo(base, token)
        if zen.is_published(args.discard_draft):
            sys.exit(f"Record {args.discard_draft} is published; only unpublished drafts are discarded.")
        if not zen.discard(args.discard_draft):
            sys.exit(1)
        return
    if args.add_description_note:
        rid, note_file = args.add_description_note
        if not Path(note_file).name.startswith(f"{rid}-"):
            sys.exit(f"The note file must be named {rid}-*.html for record {rid} (got {Path(note_file).name}).")
        if args.replaces is not None and not Path(args.replaces).name.startswith(f"{rid}-"):
            sys.exit(f"The note to replace must be named {rid}-*.html for record {rid} (got {Path(args.replaces).name}).")
        try:
            old_note = Path(args.replaces).read_text(encoding="utf-8") if args.replaces is not None else None
            # A dry run reads only the public record and never sends the token
            Zenodo(base, "" if args.dry_run else token).add_description_note(
                rid, Path(note_file).read_text(encoding="utf-8"), dry_run=args.dry_run, replaces=old_note)
        except RuntimeError as e:
            sys.exit(f"Adding the note failed: {e}")
        return
    if args.add_variant_link:
        rid, doi = args.add_variant_link
        try:
            check_companion_doi(doi, base)
            Zenodo(base, token).add_variant_link(rid, doi)
        except RuntimeError as e:
            sys.exit(f"Adding the link failed: {e}")
        return
    if not args.directory:
        ap.error("directory is required")
    variant = metadata.read_provenance(args.directory)["variant"].upper()
    # One record per feed variant, never shared
    concept = args.concept_id or os.environ.get(f"ZENODO_CONCEPT_ID_{variant}")
    other = "RAW" if variant == "PROCESSED" else "PROCESSED"
    companion = os.environ.get(f"ZENODO_CONCEPT_DOI_{other}")
    try:
        result = upload_directory(args.directory, base, token,
                                  concept, args.publish, companion, args.new_record, args.allow_older,
                                  args.draft_file, args.check_stamped)
    except Exception as e:
        sys.exit(f"Upload failed: {e}")
    print(result)
    if args.result_json:
        args.result_json.write_text(json.dumps(result) + "\n", encoding="utf-8")
    if not concept:
        print(f"New record: set ZENODO_CONCEPT_ID_{variant}={result['concept_id']} for later versions.")


if __name__ == "__main__":
    main()
