"""Byte offsets, feed statistics and the download client's selection logic."""

import argparse
import hashlib
import zipfile

import pytest

from src import transitous_archive as client
from src.archive import locate_members
from src.feedstats import bbox, gtfs_stats


STOP_TIMES = "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n" + "".join(
    f"{t},08:0{k}:00,08:0{k}:00,s{k},{k}\n" for t in ("t1", "t2", "t3") for k in range(3))


def _gtfs(path, stops, stop_times=STOP_TIMES):
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("agency.txt", "agency_id,agency_name\na,A\n")
        z.writestr("routes.txt", "route_id\nr1\nr2\n")
        z.writestr("trips.txt", "route_id,service_id,trip_id\nr1,s,t1\nr1,s,t2\nr2,s,t3\n")
        if stop_times is not None:
            z.writestr("stop_times.txt", stop_times)
        z.writestr("calendar.txt", "service_id,start_date,end_date\ns,20260105,20260630\n")
        z.writestr("calendar_dates.txt", "service_id,date,exception_type\ns,20260801,1\ns,20250101,2\n"
                   "s,20260231,1\ns,99991231,1\n")
        z.writestr("stops.txt", "stop_id,stop_lat,stop_lon\n" +
                   "".join(f"s{i},{lat},{lon}\n" for i, (lat, lon) in enumerate(stops)))


@pytest.mark.parametrize("force_zip64", [False, True])
def test_offsets_point_at_original_bytes(tmp_path, force_zip64):
    feeds = {"de_a.gtfs.zip": b"A" * 1000, "de_ä.gtfs.zip": bytes(range(256)) * 7}
    metas = {n: {"checksum": hashlib.sha256(b).hexdigest()} for n, b in feeds.items()}
    shard = tmp_path / "feeds_def.zip"
    with zipfile.ZipFile(shard, "w", zipfile.ZIP_STORED) as zf:
        for name, data in feeds.items():
            with zf.open(zipfile.ZipInfo(name), "w", force_zip64=force_zip64) as dst:
                dst.write(data)
    locate_members(shard, metas)
    raw = shard.read_bytes()
    for name, data in feeds.items():
        m = metas[name]
        assert raw[m["offset"]:m["offset"] + m["length"]] == data


def test_locate_members_rejects_mismatch(tmp_path):
    shard = tmp_path / "feeds_abc.zip"
    with zipfile.ZipFile(shard, "w", zipfile.ZIP_STORED) as zf:
        zf.writestr("at_x.gtfs.zip", b"real bytes")
    with pytest.raises(ValueError):
        locate_members(shard, {"at_x.gtfs.zip": {"checksum": "0" * 64}})


def test_gtfs_stats(tmp_path):
    p = tmp_path / "md_x.gtfs.zip"
    _gtfs(p, [(47.0, 28.8), (46.5, 29.1), (0, 0), ("", "")])
    s = gtfs_stats(p)
    assert s["parse_status"] == "ok"
    # calendar_dates removals (exception_type 2) do not extend the range
    assert (s["service_start"], s["service_end"]) == ("2026-01-05", "2026-08-01")
    assert (s["agency_count"], s["route_count"], s["trip_count"], s["stop_count"]) == (1, 2, 3, 4)
    assert s["trips_without_stop_times"] == 0
    # (0, 0) placeholders and empty coordinates are ignored
    assert (s["min_lon"], s["min_lat"], s["max_lon"], s["max_lat"]) == (28.8, 46.5, 29.1, 47.0)


def test_trips_without_stop_times_detects_cut_between_rows(tmp_path):
    # A stop_times.txt sorted by trip_id and cut after a complete row, partway through
    # trip t2: the file still parses and ends with a newline, but t3 has no stop times
    # (the defect of the Great Britain BODS feed of 27 November 2026).
    cut = STOP_TIMES[:STOP_TIMES.index("t2,08:01")]
    assert cut.endswith("\n")
    p = tmp_path / "gb_cut.gtfs.zip"
    _gtfs(p, [(52.0, -1.0)], stop_times=cut)
    s = gtfs_stats(p)
    assert s["parse_status"] == "ok"
    assert (s["trip_count"], s["trips_without_stop_times"]) == (3, 1)


def test_trips_without_stop_times_empty_when_table_missing(tmp_path):
    p = tmp_path / "xx_nost.gtfs.zip"
    _gtfs(p, [(52.0, -1.0)], stop_times=None)
    assert gtfs_stats(p)["trips_without_stop_times"] is None


def test_gtfs_stats_bad_inputs(tmp_path):
    bad = tmp_path / "xx_bad.gtfs.zip"
    bad.write_bytes(b"not a zip")
    assert gtfs_stats(bad)["parse_status"] == "bad_zip"
    netex = tmp_path / "fr_x.netex.zip"
    netex.write_bytes(b"")
    assert gtfs_stats(netex)["parse_status"] == "not_parsed_netex"


def test_bbox_trims_outliers_only_for_large_feeds():
    lons = [10.0 + i / 1000 for i in range(2000)] + [159.0]
    lats = [50.0] * 2000 + [0.0]
    assert bbox(lons, lats)[2] < 13            # the stop at 159 E is ignored
    assert bbox([10.0, 159.0], [50.0, 0.0]) == (10.0, 0.0, 159.0, 50.0)   # small feed: exact


def test_pick_version_by_snapshot_date_not_creation_order():
    vs = sorted([{"version": "2026-03-02"}, {"version": "2026-01-19"}, {"version": "2026-11-30"}],
                key=lambda v: v["version"])
    assert client.pick_version(vs)["version"] == "2026-11-30"
    assert client.pick_version(vs, date="2026-02-01")["version"] == "2026-01-19"
    assert client.pick_version(vs, date="2026-03-02")["version"] == "2026-03-02"
    with pytest.raises(SystemExit):
        client.pick_version(vs, date="2025-12-31")


def _args(**kw):
    base = dict(country=None, region=None, feed=None, search=None, bbox=None, active_on=None)
    base.update(kw)
    return argparse.Namespace(**base)


ROWS = [
    {"archive_filename": "de_DELFI.gtfs.zip", "region_code": "de", "country_code": "DE", "feed_name": "DELFI",
     "publisher_name": "", "min_lon": "6", "min_lat": "47", "max_lon": "15", "max_lat": "55",
     "service_start": "2026-01-01", "service_end": "2026-06-30"},
    {"archive_filename": "au-nsw_x.gtfs.zip", "region_code": "au-nsw", "country_code": "AU", "feed_name": "NSW",
     "publisher_name": "TfNSW", "min_lon": "", "min_lat": "", "max_lon": "", "max_lat": "",
     "service_start": "", "service_end": ""},
]


def test_select_filters():
    names = lambda a: [r["archive_filename"] for r in client.select(ROWS, a)]
    assert names(_args(country="au")) == ["au-nsw_x.gtfs.zip"]
    assert names(_args(region="au-nsw")) == ["au-nsw_x.gtfs.zip"]
    assert names(_args(feed=["de_DELFI"])) == ["de_DELFI.gtfs.zip"]
    assert names(_args(feed=["*.gtfs.zip"])) == ["de_DELFI.gtfs.zip", "au-nsw_x.gtfs.zip"]
    assert names(_args(search="tfnsw")) == ["au-nsw_x.gtfs.zip"]
    assert names(_args(bbox="7.3,51.4,7.6,51.6")) == ["de_DELFI.gtfs.zip"]   # Dortmund
    assert names(_args(active_on="2026-07-01")) == []
    assert names(_args(active_on="2026-03-15")) == ["de_DELFI.gtfs.zip"]


def _flaky_server(versions, calls):
    """HTTP server whose first transfer breaks off halfway. `versions` lists the
    file served on each request (a change between requests simulates an update
    on the server); ETag and If-Range behave as in nginx."""
    import http.server
    import threading

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *a):
            pass

        def do_GET(self):
            payload = versions[min(len(calls), len(versions) - 1)]
            etag = '"%s"' % hashlib.sha256(payload).hexdigest()[:16]
            rng = self.headers.get("Range")
            if rng and self.headers.get("If-Range") not in (None, etag):
                rng = None                          # changed file: send it whole
            start = int(rng.split("=")[1].split("-")[0]) if rng else 0
            calls.append(start)
            body = payload[start:]
            self.send_response(206 if rng else 200)
            if rng:
                self.send_header("Content-Range", f"bytes {start}-{len(payload) - 1}/{len(payload)}")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("ETag", etag)
            self.send_header("Last-Modified", f"Mon, 30 Nov 2026 10:0{versions.index(payload)}:00 GMT")
            self.end_headers()
            if len(calls) == 1:                     # first transfer: stop halfway
                self.wfile.write(body[: len(body) // 2])
                self.wfile.flush()
                self.connection.shutdown(2)
                return
            self.wfile.write(body)

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def test_download_resumes_after_broken_connection(tmp_path):
    """A server that drops the first transfer halfway: the file must still complete."""
    import src.archive as archive
    payload = bytes(range(256)) * 4096          # 1 MiB
    calls = []
    server = _flaky_server([payload], calls)
    try:
        archive.RETRY_DELAY = 0
        dest = tmp_path / "x.gtfs.zip"
        info = {}
        digest = archive.download_file(f"http://127.0.0.1:{server.server_port}/x", dest, info=info)
    finally:
        server.shutdown()
    assert info["last_modified"] == "Mon, 30 Nov 2026 10:00:00 GMT"   # kept across the 206 resume
    assert dest.read_bytes() == payload
    assert digest == hashlib.sha256(payload).hexdigest()
    assert calls[0] == 0 and calls[1] > 0        # second request resumed, did not restart


def test_download_restarts_when_file_changed_during_resume(tmp_path):
    """Same length, new content after the break: never join old start to new end."""
    import src.archive as archive
    old = bytes(range(256)) * 4096
    new = bytes(reversed(range(256))) * 4096
    calls = []
    server = _flaky_server([old, new], calls)
    try:
        archive.RETRY_DELAY = 0
        dest = tmp_path / "x.gtfs.zip"
        info = {}
        digest = archive.download_file(f"http://127.0.0.1:{server.server_port}/x", dest, info=info)
    finally:
        server.shutdown()
    assert info["last_modified"] == "Mon, 30 Nov 2026 10:01:00 GMT"   # time of the new file, not the old
    assert dest.read_bytes() == new
    assert digest == hashlib.sha256(new).hexdigest()
    assert calls == [0, 0]                       # If-Range failed, so the second request was whole


def test_dates_must_be_iso():
    assert client.iso_date("2026-01-15") == "2026-01-15"
    for bad in ("2026-1-15", "2026-02-30", "15.01.2026", "2026-01-15T00:00"):
        with pytest.raises(argparse.ArgumentTypeError):
            client.iso_date(bad)


def test_feed_name_with_dots():
    rows = [dict(ROWS[0], archive_filename="es_Ferry-Fred.Olsen.gtfs.zip")]
    assert len(client.select(rows, _args(feed=["es_Ferry-Fred.Olsen"]))) == 1


def test_merged_requests_stay_bounded():
    mb = 1 << 20
    rows = [{"shard_file": "s.zip", "offset": "0", "length": str(500 * mb)},
            {"shard_file": "s.zip", "offset": str(500 * mb), "length": str(2048 * mb)},
            {"shard_file": "s.zip", "offset": str(2548 * mb), "length": "10"}]
    groups = client._groups(rows)
    assert [len(g["rows"]) for g in groups] == [1, 1, 1]
    assert all(g["end"] - g["start"] < client.MAX_GROUP or len(g["rows"]) == 1 for g in groups)
    small = [{"shard_file": "s.zip", "offset": str(i * 100), "length": "100"} for i in range(5)]
    assert len(client._groups(small)) == 1 and len(client._groups(small, merge=False)) == 5


def _built_version(tmp_path, scope="complete"):
    """A tiny but complete version directory, as archive.py writes it."""
    from src import metadata
    d = tmp_path / "v"
    d.mkdir(parents=True)
    feed = tmp_path / "md_x.gtfs.zip"
    _gtfs(feed, [(47.0, 28.8)])
    with zipfile.ZipFile(d / "feeds_mno.zip", "w", zipfile.ZIP_STORED) as zf:
        zf.write(feed, "md_x.gtfs.zip")
    meta = {"archive_filename": "md_x.gtfs.zip", "shard_file": "feeds_mno.zip", "in_license_list": True,
            "checksum": hashlib.sha256(feed.read_bytes()).hexdigest(), "parse_status": "ok",
            "source": "https://example.org/feed.zip?api_key=SECRET123&x=1"}
    from src.archive import locate_members
    locate_members(d / "feeds_mno.zip", {"md_x.gtfs.zip": meta})
    metadata.write_catalog(d / "catalog.csv", [meta])
    (d / "license.json").write_text("[]")
    (d / "01_LICENSE.md").write_text("x")
    prov = {"snapshot_date": "2026-11-30", "source_url": "https://example.org/", "variant": "raw",
            "variant_description": "Raw.", "license_source": "https://example.org/license.json (Last-Modified x)",
            "license_sha256": "0" * 64, "archived_at": "2026-12-01T00:00:00+00:00", "scope": scope,
            "feeds_archived": 1}
    metadata.write_all(d, prov)
    return d


def test_upload_refuses_partial_builds_and_stray_files(tmp_path):
    from src import zenodo_upload as zu
    d = _built_version(tmp_path, scope="partial: country=MD")
    with pytest.raises(RuntimeError, match="partial test build"):
        zu.upload_directory(d, zu.PRODUCTION, "token", None, new_record=True)
    d2 = _built_version(tmp_path / "b")
    assert {p.name for p in zu.upload_files(d2)} >= {"catalog.csv", "feeds_mno.zip", "sha256sums.txt"}
    (d2 / "feeds_abc.zip").write_bytes(b"stale shard from an earlier build")
    with pytest.raises(RuntimeError, match="unexpected"):
        zu.upload_files(d2)


def test_catalog_redacts_keys_and_keeps_attribution(tmp_path):
    from src import metadata
    d = _built_version(tmp_path)
    row = metadata.read_catalog(d / "catalog.csv")[0]
    assert "SECRET123" not in row["source_url"] and "api_key=REDACTED&x=1" in row["source_url"]
    assert "attribution_text" in row and "file_licenses" in row
    import json
    dp = json.loads((d / "datapackage.json").read_text())
    assert [l["name"] for l in dp["licenses"]] == ["various"]
    assert dp["sources"][1]["path"] == "https://example.org/license.json"
    assert "license:" not in (d / "CITATION.cff").read_text()


def test_client_download_all_resumes_whole_files(tmp_path):
    """download-all fetches whole record files; a broken transfer resumes."""
    payload = bytes(range(256)) * 4096
    calls = []
    server = _flaky_server([payload], calls)
    try:
        client.RETRIES, sleep = 3, client.time.sleep
        client.time.sleep = lambda s: None
        ok = client.fetch_file(f"http://127.0.0.1:{server.server_port}/f", tmp_path / "f.zip",
                               hashlib.sha256(payload).hexdigest())
    finally:
        client.time.sleep = sleep
        server.shutdown()
    assert ok and (tmp_path / "f.zip").read_bytes() == payload
    assert calls[0] == 0 and calls[1] > 0


def test_software_lookup_failure_does_not_stop_build(monkeypatch):
    from src import archive
    import requests

    def boom(*a, **k):
        raise requests.ConnectionError("no network")
    monkeypatch.setattr(archive.requests, "get", boom)
    monkeypatch.setattr(archive.time, "sleep", lambda s: None)
    sw = archive.software_state("2026-10-05T23:59:59Z", "processed")
    assert sw["transitous"]["commit"] is None and "no network" in sw["transitous"]["error"]
    assert sw["gtfsclean"]["commit"] is None
    assert "gtfsclean" not in archive.software_state("2026-11-30T23:59:59Z", "raw")


def test_companion_doi_must_match_target():
    from src.zenodo_upload import PRODUCTION, SANDBOX, check_companion_doi
    check_companion_doi("10.5281/zenodo.123", PRODUCTION)
    check_companion_doi("10.5072/zenodo.123", SANDBOX)
    for doi, base in [("10.5072/zenodo.123", PRODUCTION),        # sandbox DOI left over after the switch
                      ("10.5281/zenodo.123", SANDBOX),
                      ("https://doi.org/10.5281/zenodo.123", PRODUCTION),
                      ("10.5281/zenodo.123 ", PRODUCTION), ("", PRODUCTION)]:
        with pytest.raises(RuntimeError):
            check_companion_doi(doi, base)


def test_feed_status_from_transitous_feed_list(monkeypatch):
    import io
    import json
    import tarfile
    import src.archive as archive

    def tar_with(files):
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w:gz") as tar:
            for name, data in files.items():
                data = data if isinstance(data, bytes) else json.dumps(data).encode()
                info = tarfile.TarInfo(name)
                info.size = len(data)
                tar.addfile(info, io.BytesIO(data))
        return buf.getvalue()

    def serve(body):
        class Resp:
            content = body

            def raise_for_status(self):
                pass
        monkeypatch.setattr(archive.requests, "get", lambda *a, **k: Resp())

    fr_now = [
            {"name": "ok-feed", "type": "http"},
            {"name": "m", "type": "mobility-database", "mdb-id": "mdb-1847"},
            {"name": "m", "type": "mobility-database", "mdb-id": "mdb-1848", "skip": True},   # realtime twin
            {"name": "hrt", "type": "transitland-atlas", "transitland-atlas-id": "f-hrt", "skip": True},
            {"name": "hrt", "type": "transitland-atlas", "transitland-atlas-id": "f-hrt~rt"},   # realtime only
            {"name": "gone-id", "type": "mobility-database", "mdb-id": "mdb-9999", "skip": True},
            {"name": "old-feed", "type": "http", "skip": True, "skip-reason": "routes.txt  missing"},
            {"name": "rt", "type": "url", "url": "https://x/rt.pb", "spec": "gtfs-rt"},
            # Montpellier TAM pattern: skipped http source plus an active same-name url source
            # without spec. MOTIS imports the cached ZIP, and the licence list omits it.
            {"name": "tam", "type": "http", "skip": True},
            {"name": "tam", "type": "url", "url": "https://x/tam-rt"},
            {"name": "nx", "type": "http", "spec": "netex"},
            {"name": "recent-skip", "type": "http", "skip": True},
            {"name": "new-then-skip", "type": "http", "skip": True}]
    serve(tar_with({
        "transitous-abc/feeds/fr.json": {"sources": fr_now},
        "transitous-abc/feeds/xx.json": b"{ broken json",
        "transitous-abc/feeds/yy.json": {},
        "transitous-abc/feeds/zz.json": {"sources": None},
        "transitous-abc/src/feeds/ignored.json": {"sources": [{"name": "x"}]},
    }))
    kinds = {"mdb_ok": True, "transitland_ok": True, "mdb": {"mdb-1847": "static", "mdb-1848": "none"},
             "transitland": {"f-hrt": "static", "f-hrt~rt": "none"}}
    status = archive.transitous_feed_status("abc", kinds=kinds)
    files = status["files"]
    assert files["fr_ok-feed.gtfs.zip"] == {"transitous_status": "active", "skip_reason": "",
                                           "source_type": "http", "registry_id": ""}
    assert (files["fr_m.gtfs.zip"]["transitous_status"], files["fr_m.gtfs.zip"]["registry_id"]) == ("active", "mdb-1847")
    # The realtime twin must not make a skipped timetable look active
    assert (files["fr_hrt.gtfs.zip"]["transitous_status"], files["fr_hrt.gtfs.zip"]["registry_id"]) == ("skipped", "f-hrt")
    # A registry ID missing from the registry: status unknown, so the file is kept
    assert files["fr_gone-id.gtfs.zip"]["transitous_status"] == ""
    assert files["fr_old-feed.gtfs.zip"]["skip_reason"] == "routes.txt missing"
    assert "fr_nx.netex.zip" in files and "fr_rt.gtfs.zip" not in files and "src_x.gtfs.zip" not in files
    assert files["fr_tam.gtfs.zip"]["transitous_status"] == "active"
    assert status["broken_regions"] == ["xx", "yy", "zz"]

    # A registry that could not be read makes its sources unknown, never active or skipped
    status2 = archive.transitous_feed_status("abc", kinds={**kinds, "mdb_ok": False})
    assert status2["files"]["fr_m.gtfs.zip"]["transitous_status"] == ""

    feeds = [{"archive_filename": "fr_ok-feed.gtfs.zip", "in_license_list": True},
             {"archive_filename": "fr_old-feed.gtfs.zip"},
             {"archive_filename": "fr_gone.gtfs.zip"},
             {"archive_filename": "fr_gone-but-listed.gtfs.zip", "in_license_list": True},
             {"archive_filename": "xx_unknown.gtfs.zip"},
             {"archive_filename": "fr_gone-id.gtfs.zip"},
             {"archive_filename": "fr_recent-skip.gtfs.zip"},
             {"archive_filename": "fr_new-then-skip.gtfs.zip"}]
    archive.apply_feed_status(feeds, status)
    assert [f["transitous_status"] for f in feeds] == ["active", "skipped", "not_in_feed_list",
                                                       "not_in_feed_list", "", "", "skipped", "skipped"]
    # The feed list a week earlier: recent-skip was still active, new-then-skip did not exist yet
    # (it may have been active in between). Both may still be in the import the routers serve.
    fr_before = [dict(e) for e in fr_now if e["name"] != "new-then-skip"]
    for e in fr_before:
        if e["name"] == "recent-skip":
            del e["skip"]
        if e["name"] == "old-feed":     # edits that keep the source skipped do not count
            e["skip-reason"], e["url-override"] = "older reason", "https://x/old.zip"
    before = {"entries": archive._entries_by_file({"fr": fr_before}), "broken_regions": []}
    assert archive.split_unused(feeds)[1] == []            # not marked: nothing is left out
    archive.mark_unchanged(feeds, status, before)
    kept, left_out = archive.split_unused(feeds)
    assert [f["archive_filename"] for f in left_out] == ["fr_old-feed.gtfs.zip", "fr_gone.gtfs.zip"]
    assert len(kept) == 6
    # An unreadable earlier feed list keeps every file
    archive.mark_unchanged(feeds, status, {"error": "x"})
    assert archive.split_unused(feeds)[1] == []

    # An unreadable feed list leaves the columns empty and keeps every file
    archive.apply_feed_status(feeds, {"commit": None, "error": "x"})
    assert {f["transitous_status"] for f in feeds} == {""} and archive.split_unused(feeds)[1] == []
    assert archive.transitous_feed_status(None)["error"]
    # A source archive without readable region files is an error, not "every feed removed"
    serve(tar_with({"transitous-abc/feeds/yy.json": {}, "transitous-abc/README.md": b"x"}))
    assert "files" not in archive.transitous_feed_status("abc", kinds=kinds)


def test_source_kind_follows_transitous_rules():
    from src.archive import source_kind, _file_status
    kinds = {"mdb_ok": True, "transitland_ok": True, "mdb": {"mdb-2": "none"},
             "transitland": {"f-dash": "static", "f-dash~rt": "none"}}
    # Never downloaded, but MOTIS imports an existing ZIP for an active url source with spec gtfs (default)
    assert source_kind({"type": "url", "url": "https://x/a.zip"}, kinds) == "static"
    assert source_kind({"type": "url", "url": "https://x/a.pb", "spec": "gtfs-rt"}, kinds) == "none"
    assert source_kind({"type": "http", "url": "https://gtfsrt.example/GTFS/x.zip"}, kinds) == "static"
    assert source_kind({"type": "http", "spec": "netex"}, kinds) == "static"
    assert source_kind({"type": "http", "spec": "gtfs-rt"}, kinds) == "none"
    assert source_kind({"type": "transitland-atlas", "transitland-atlas-id": "f-dash~rt"}, kinds) == "none"
    assert source_kind({"type": "mobility-database", "mdb-id": "mdb-2"}, kinds) == "none"
    assert source_kind({"type": "mobility-database", "mdb-id": "mdb-3"}, kinds) == "unknown"
    assert source_kind({"type": "transitland-atlas", "transitland-atlas-id": "f-dash"},
                       {**kinds, "transitland_ok": False}) == "unknown"
    s = _file_status([({"type": "http", "skip": True, "skip-reason": "expired"}, "static"),
                      ({"type": "http", "skip": True, "skip-reason": "other"}, "static")])
    assert s == {"transitous_status": "skipped", "skip_reason": "expired", "source_type": "http", "registry_id": ""}
    assert _file_status([({"type": "url"}, "none")]) is None


def test_mirror_capture_time_from_parent_listing(monkeypatch):
    import src.archive as archive
    html = ('<a href="2026-11-23/">2026-11-23/</a>   23-Nov-2026 20:28   -\n'
            '<a href="2026-11-30/">2026-11-30/</a>   30-Nov-2026 20:29   -\n')
    seen = []
    monkeypatch.setattr(archive, "fetch_directory_index", lambda url: seen.append(url) or html)
    assert archive.mirror_capture_time("https://m.example/t/2026-11-30/") == "2026-11-30T20:29:00Z"
    assert seen == ["https://m.example/t/"]
    assert archive.mirror_capture_time("https://m.example/t/2026-12-07/") is None
    # A folder edited on a later day does not give the capture time
    html2 = '<a href="2026-01-19/">2026-01-19/</a>   21-Jan-2026 11:16   -\n'
    monkeypatch.setattr(archive, "fetch_directory_index", lambda url: html2)
    assert archive.mirror_capture_time("https://m.example/t/2026-01-19/") is None
    assert archive.mirror_capture_time("https://api.transitous.org/gtfs/") is None


def test_full_build_leaves_out_unused_files(tmp_path, monkeypatch, capsys):
    """End to end on a local server: an unused file goes to not_archived.csv, not into a shard."""
    import csv
    import functools
    import http.server
    import json
    import threading
    import src.archive as archive

    import os
    from datetime import datetime, timezone
    snap = tmp_path / "srv" / "snap"
    snap.mkdir(parents=True)
    feed = tmp_path / "feed.zip"
    with zipfile.ZipFile(feed, "w") as z:
        z.writestr("stops.txt", "stop_id,stop_name,stop_lat,stop_lon\ns1,A,48.85,2.35\n")
        z.writestr("calendar.txt", "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                                   "x,1,1,1,1,1,0,0,20261101,20270131\n")
    for name in ("fr_a.gtfs.zip", "fr_old.gtfs.zip", "fr_nosrc.gtfs.zip"):
        (snap / name).write_bytes(feed.read_bytes())
    # fr_a changed on the server after the listing was read: the listing size is wrong, and the
    # catalogue must take the time of the new file (the server's Last-Modified) instead
    changed = datetime(2026, 12, 1, 5, 6, tzinfo=timezone.utc).timestamp()
    os.utime(snap / "fr_a.gtfs.zip", (changed, changed))
    # Unchanged files: the server's Last-Modified matches the listing (as on the mirror and the API)
    for name, t in (("fr_nosrc.gtfs.zip", datetime(2026, 11, 30, 9, 0, 30, tzinfo=timezone.utc)),
                    ("fr_old.gtfs.zip", datetime(2024, 4, 2, 8, 12, tzinfo=timezone.utc))):
        os.utime(snap / name, (t.timestamp(), t.timestamp()))
    (snap / "license.json").write_text(json.dumps([
        {"filename": "fr_a.gtfs.zip", "country_code": "FR", "source": "https://example.org/a.zip", "human_name": "A"},
        # Listed without a source URL: still listed, so never left out
        {"filename": "fr_nosrc.gtfs.zip", "country_code": "FR", "human_name": "N", "spdx_license_identifier": "CC0-1.0"}]))

    def license_written(day, hhmm="03:08"):
        # The licence time comes from the Last-Modified of the response (the file's mtime here),
        # not from the listing row, which may describe another copy
        t = datetime(2026, int(day[5:7]), int(day[8:10]), int(hhmm[:2]), int(hhmm[3:]), tzinfo=timezone.utc).timestamp()
        os.utime(snap / "license.json", (t, t))
    license_written("2026-11-30")
    size = feed.stat().st_size
    (snap / "index.html").write_text(
        "<html><body><pre>"
        f'<a href="fr_a.gtfs.zip">fr_a.gtfs.zip</a>   30-Nov-2026 10:00   {size + 7}\n'
        f'<a href="fr_old.gtfs.zip">fr_old.gtfs.zip</a>   02-Apr-2024 08:12   {size}\n'
        f'<a href="fr_nosrc.gtfs.zip">fr_nosrc.gtfs.zip</a>   30-Nov-2026 09:00   {size}\n'
        '<a href="license.json">license.json</a>   30-Nov-2026 03:08   100\n'
        "</pre></body></html>")
    handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=str(tmp_path / "srv"))
    monkeypatch.setattr(http.server.SimpleHTTPRequestHandler, "log_message", lambda *a: None)
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_address[1]}/snap/"

    monkeypatch.setattr(archive, "software_state", lambda until, variant: {"captured_before": until, "transitous": {
        "repository": "https://github.com/public-transport/transitous", "commit": "abc" * 13 + "a",
        "date": "2026-11-30T18:00:00Z"}})
    entries = {"fr_a.gtfs.zip": [{"name": "a", "type": "http"}],
               "fr_old.gtfs.zip": [{"name": "old", "type": "http", "skip": True}],
               "fr_nosrc.gtfs.zip": [{"name": "nosrc", "type": "http", "skip": True}]}
    good_before = lambda captured, *a, **k: {"time": "2026-11-23T23:59:59Z", "commit": "b" * 40,
                                             "entries": entries, "broken_regions": []}
    monkeypatch.setattr(archive, "feed_entries_before", good_before)
    good_status = lambda commit, *a, **k: {
        "commit": commit, "broken_regions": [], "entries": entries, "files": {
            "fr_a.gtfs.zip": {"transitous_status": "active", "skip_reason": "", "source_type": "http", "registry_id": ""},
            "fr_old.gtfs.zip": {"transitous_status": "skipped", "skip_reason": "expired", "source_type": "http",
                                "registry_id": ""},
            "fr_nosrc.gtfs.zip": {"transitous_status": "skipped", "skip_reason": "x", "source_type": "http",
                                  "registry_id": ""}}}
    monkeypatch.setattr(archive, "transitous_feed_status", good_status)
    out = tmp_path / "out"
    try:
        ok, failed = archive.download_all_feeds(output_dir=out, base_url=base, snapshot_date="2026-11-30",
                                                variant="raw", max_workers=1, verbose=False)
    finally:
        server.shutdown()
    assert (ok, failed) == (2, 0)
    catalog = list(csv.DictReader(open(out / "catalog.csv")))
    assert [r["archive_filename"] for r in catalog] == ["fr_a.gtfs.zip", "fr_nosrc.gtfs.zip"]
    assert catalog[0]["transitous_status"] == "active"
    assert catalog[0]["source_last_modified"] == "2026-12-01T05:06:00Z"      # changed during the build
    assert catalog[1]["source_last_modified"] == "2026-11-30T09:00:00Z"      # from the listing
    left = list(csv.DictReader(open(out / "not_archived.csv")))
    assert [(r["archive_filename"], r["skip_reason"], r["in_license_list"]) for r in left] == \
        [("fr_old.gtfs.zip", "expired", "false")]
    with zipfile.ZipFile(out / "feeds_f.zip") as z:
        assert z.namelist() == ["fr_a.gtfs.zip", "fr_nosrc.gtfs.zip"]
        assert [i.date_time for i in z.infolist()] == [(2026, 12, 1, 5, 6, 0), (2026, 11, 30, 9, 0, 0)]
    dp = json.loads((out / "datapackage.json").read_text())
    assert dp["transitous_snapshot"]["files_not_archived"] == 1
    assert dp["transitous_snapshot"]["exclusion"]["applied"] is True
    assert dp["transitous_snapshot"]["license_time"] == "2026-11-30T03:08:00Z"
    assert dp["transitous_snapshot"]["feed_list_before"]["commit"] == "b" * 40
    assert "not-archived" in [r["name"] for r in dp["resources"]]
    assert "not_archived.csv" in (out / "sha256sums.txt").read_text()
    assert "**Files left out:** 1 files" in (out / "00_README.md").read_text()
    assert "not_archived" in [r["@id"] for r in json.loads((out / "croissant.json").read_text())["recordSet"]]

    # A licence list newer than the capture time cannot show what was used then: keep everything
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_address[1]}/snap/"
    license_written("2026-12-02")
    out2 = tmp_path / "out2"
    try:
        ok, failed = archive.download_all_feeds(output_dir=out2, base_url=base, snapshot_date="2026-11-30",
                                                variant="raw", max_workers=1, verbose=False)
        assert (ok, failed) == (3, 0)
        assert json.loads((out2 / "datapackage.json").read_text())["transitous_snapshot"]["exclusion"]["applied"] is False
        assert "**No files left out:**" in (out2 / "00_README.md").read_text()
        # A licence list more than two days older than the capture time: keep everything
        license_written("2026-11-27")
        out5 = tmp_path / "out5"
        assert archive.download_all_feeds(output_dir=out5, base_url=base, snapshot_date="2026-11-30",
                                          variant="raw", max_workers=1, verbose=False) == (3, 0)
        excl = json.loads((out5 / "datapackage.json").read_text())["transitous_snapshot"]["exclusion"]
        assert excl["applied"] is False and "more than two days older" in excl["reason"]
        # A source skipped within the last week may still be in the import the routers serve: kept
        license_written("2026-11-30")
        monkeypatch.setattr(archive, "feed_entries_before", lambda captured, *a, **k: {
            **good_before(captured), "entries": {**entries, "fr_old.gtfs.zip": [{"name": "old", "type": "http"}]}})
        out6 = tmp_path / "out6"
        assert archive.download_all_feeds(output_dir=out6, base_url=base, snapshot_date="2026-11-30",
                                          variant="raw", max_workers=1, verbose=False) == (3, 0)
        assert json.loads((out6 / "datapackage.json").read_text())["transitous_snapshot"]["files_not_archived"] == 0
        # An unreadable feed list of a week earlier stops the build
        monkeypatch.setattr(archive, "feed_entries_before", lambda captured, *a, **k: {
            "time": "2026-11-23T23:59:59Z", "commit": None, "error": "no Transitous commit for the time"})
        capsys.readouterr()
        assert archive.download_all_feeds(output_dir=tmp_path / "out7", base_url=base, snapshot_date="2026-11-30",
                                          variant="raw", max_workers=1, verbose=False) == (0, 0)
        assert "Could not read the Transitous feed list of 2026-11-23" in capsys.readouterr().out
        # ... and with --allow-missing-feed-status, the version keeps every file and says why
        out8 = tmp_path / "out8"
        assert archive.download_all_feeds(output_dir=out8, base_url=base, snapshot_date="2026-11-30", variant="raw",
                                          max_workers=1, verbose=False, allow_missing_feed_status=True) == (3, 0)
        excl = json.loads((out8 / "datapackage.json").read_text())["transitous_snapshot"]["exclusion"]
        assert excl["applied"] is False and "week before" in excl["reason"]
        monkeypatch.setattr(archive, "feed_entries_before", good_before)
        # A file named in the source's MOTIS config.yml is kept whatever the feed list says
        (snap / "config.yml").write_text("timetable:\n  datasets:\n    fr-old:\n      path: fr_old.gtfs.zip\n")
        out9 = tmp_path / "out9"
        assert archive.download_all_feeds(output_dir=out9, base_url=base, snapshot_date="2026-11-30",
                                          variant="raw", max_workers=1, verbose=False) == (3, 0)
        snap9 = json.loads((out9 / "datapackage.json").read_text())["transitous_snapshot"]
        assert snap9["files_not_archived"] == 0 and snap9["motis_config"]["paths"] == 1
        (snap / "config.yml").unlink()
        # A registry failure with --allow-missing-feed-status keeps every file and says why
        monkeypatch.setattr(archive, "transitous_feed_status", lambda commit, *a, **k: {
            **good_status(commit), "registry": {"errors": ["mobility-database: 503"]}})
        out10 = tmp_path / "out10"
        assert archive.download_all_feeds(output_dir=out10, base_url=base, snapshot_date="2026-11-30", variant="raw",
                                          max_workers=1, verbose=False, allow_missing_feed_status=True) == (3, 0)
        excl = json.loads((out10 / "datapackage.json").read_text())["transitous_snapshot"]["exclusion"]
        assert excl["applied"] is False and "mobility-database: 503" in excl["reason"]
        # An unreadable feed registry stops the build
        monkeypatch.setattr(archive, "transitous_feed_status", lambda commit, *a, **k: {
            "commit": commit, "broken_regions": [], "files": {}, "registry": {"errors": ["transitland-atlas: 403"]}})
        capsys.readouterr()
        assert archive.download_all_feeds(output_dir=tmp_path / "out4", base_url=base, snapshot_date="2026-11-30",
                                          variant="raw", max_workers=1, verbose=False) == (0, 0)
        assert "Could not read a feed registry" in capsys.readouterr().out
        # An empty licence list stops the build (with a readable feed list, so this guard is reached)
        monkeypatch.setattr(archive, "transitous_feed_status", good_status)
        (snap / "license.json").write_text("[]")
        assert archive.download_all_feeds(output_dir=tmp_path / "out3", base_url=base, snapshot_date="2026-11-30",
                                          variant="raw", max_workers=1, verbose=False) == (0, 0)
        assert "is not a non-empty Transitous licence list" in capsys.readouterr().out
    finally:
        server.shutdown()


def test_registry_kinds_reads_both_registries_and_fails_loudly(monkeypatch):
    import io
    import json
    import tarfile
    import src.archive as archive

    def atlas_tar(files):
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w:gz") as tar:
            for name, data in files.items():
                data = data if isinstance(data, bytes) else json.dumps(data).encode()
                info = tarfile.TarInfo(name)
                info.size = len(data)
                tar.addfile(info, io.BytesIO(data))
        return buf.getvalue()

    good = atlas_tar({
        "atlas-1/feeds/a.dmfr.json": {"feeds": [
            {"id": "f-x", "urls": {"static_current": "https://x/a.zip"}},
            {"id": "f-x~rt", "urls": {"realtime_trip_updates": "https://x/rt"}},
            {"id": "f-odd", "urls": "not a dict"}]},
        "atlas-1/feeds/null.dmfr.json": {"feeds": None},          # must not crash
        "atlas-1/feeds/bad.dmfr.json": b"{ broken"})
    empty = atlas_tar({"atlas-1/README.md": b"moved"})
    mdb_csv = b"id,data_type,provider\nmdb-1,gtfs,A\nmdb-2,gtfs_rt,A\nmdb-3,,A\nmdb-4,netex_new,A\n"
    state = {"atlas": good, "mdb": mdb_csv}
    seen = {}

    class Resp:
        def __init__(self, content=b"", js=None):
            self.content, self._js = content, js

        def raise_for_status(self):
            pass

        def json(self):
            return self._js

    def fake_get(url, headers=None, timeout=None, params=None):
        if url.endswith("/commits"):
            seen["params"] = params
            return Resp(js=[{"sha": "c0ffee"}])
        if "codeload" in url:
            return Resp(state["atlas"])
        return Resp(state["mdb"])

    monkeypatch.setattr(archive.requests, "get", fake_get)
    k = archive.registry_kinds("2026-11-30T20:29:00+00:00", {"mdb-1", "mdb-2", "mdb-3", "mdb-4", "mdb-9"},
                               {"f-x", "f-x~rt", "f-odd"})
    # Malformed or unsupported records are not evidence that a feed has no timetable: unknown
    assert k["transitland"] == {"f-x": "static", "f-x~rt": "none"}
    assert k["mdb"] == {"mdb-1": "static", "mdb-2": "none"}          # mdb-3, mdb-4, mdb-9: unknown
    assert k["mdb_ok"] and k["transitland_ok"] and k["atlas_commit"] == "c0ffee" and not k["errors"]
    assert seen["params"] == {"until": "2026-11-30T20:29:00+00:00", "per_page": 1}   # encoded by requests
    # A restructured Atlas or an empty catalogue is an error, not "every ID unknown"
    state.update(atlas=empty, mdb=b"id,data_type\n")
    k = archive.registry_kinds("2026-11-30T20:29:00Z", {"mdb-1"}, {"f-x"})
    assert not k["mdb_ok"] and not k["transitland_ok"] and len(k["errors"]) == 2
    state.update(atlas=good, mdb=b"id,kind\nmdb-1,gtfs\n")        # wrong columns
    assert not archive.registry_kinds("2026-11-30T20:29:00Z", {"mdb-1"}, set())["mdb_ok"]


def test_license_list_time_sources():
    import src.archive as archive
    t = archive.license_list_time
    note = "https://a/license.json (Last-Modified Mon, 30 Nov 2026 03:08:48 GMT)"
    assert t(note, None) == "2026-11-30T03:08:48Z"
    # The operator's note on a copy wins over the copy's own server time
    assert t(note, "Thu, 03 Dec 2026 00:01:11 GMT") == "2026-11-30T03:08:48Z"
    # No zone in the note: taken as UTC, not as the host's local time
    assert t("https://a/license.json (Last-Modified Mon, 30 Nov 2026 03:08:48)", None) == "2026-11-30T03:08:48Z"
    # Else the response that returned the bytes
    assert t("https://api.example/gtfs/license.json", "Thu, 03 Dec 2026 00:01:11 GMT") == "2026-12-03T00:01:11Z"
    assert t("https://api.example/gtfs/license.json", None) is None
    # A copy (origin differs from the source): only the note counts, never the copy's server time
    assert t("https://a/license.json (Last-Modified: Mon, 30 Nov 2026 03:08:48 GMT)", "x", is_copy=True) \
        == "2026-11-30T03:08:48Z"
    assert t("https://api.transitous.org/gtfs/license.json", "Mon, 07 Dec 2026 10:00:00 GMT", is_copy=True) is None
    assert t("https://a/license.json (Last-Modified 2026-11-16)", "Mon, 07 Dec 2026 10:00:00 GMT") is None


def test_changed_file_takes_time_of_stored_bytes(tmp_path, monkeypatch):
    """First download has another size than the listing; the retry is back at the listed size with
    new bytes. The catalogue and the ZIP member must carry the time of the stored bytes."""
    import src.archive as archive
    replies = [(b"12345", "Mon, 30 Nov 2026 10:00:20 GMT"), (b"abcd", "Tue, 01 Dec 2026 07:08:09 GMT")]

    def fake_download(url, dest, info=None, **k):
        body, lm = replies.pop(0)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(body)
        info["last_modified"] = lm
        return hashlib.sha256(body).hexdigest()

    monkeypatch.setattr(archive, "download_file", fake_download)
    feed = {"filename": "fr_x.gtfs.zip", "url": "http://x/fr_x.gtfs.zip", "listing_size": 4,
            "source_last_modified": "30-Nov-2026 10:00"}
    meta = archive.process_shard("feeds_f.zip", [feed], tmp_path, verbose=False)
    assert meta[0]["source_last_modified"] == "01-Dec-2026 07:08"
    with zipfile.ZipFile(tmp_path / "feeds_f.zip") as z:
        assert z.infolist()[0].date_time == (2026, 12, 1, 7, 8, 0)
    # Changed, and the server gives no time: unknown rather than the old listing time
    replies[:] = [(b"12345", None), (b"abcd", None)]
    meta = archive.process_shard("feeds_g.zip", [feed], tmp_path, verbose=False)
    assert meta[0]["source_last_modified"] is None
    # Unchanged, header equal to the listing minute: the listing time stays
    replies[:] = [(b"abcd", "Mon, 30 Nov 2026 10:00:20 GMT")]
    assert archive.process_shard("feeds_h.zip", [feed], tmp_path, verbose=False)[0]["source_last_modified"] \
        == "30-Nov-2026 10:00"


def test_truncated_archives_are_read_errors(monkeypatch):
    """A complete HTTP response holding a cut-off gzip file: an error, not a crash."""
    import io
    import json
    import tarfile
    import src.archive as archive
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        data = json.dumps({"sources": [{"name": "a", "type": "http"}] * 200}).encode()
        info = tarfile.TarInfo("t-abc/feeds/fr.json")
        info.size = len(data)
        tar.addfile(info, io.BytesIO(data))
    cut = buf.getvalue()[:60]

    class Resp:
        content = cut

        def raise_for_status(self):
            pass

        def json(self):
            return [{"sha": "c0ffee"}]

    monkeypatch.setattr(archive.requests, "get", lambda *a, **k: Resp())
    assert "error" in archive.transitous_feed_status("abc", kinds={})
    k = archive.registry_kinds("2026-11-30T20:29:00Z", set(), {"f-x"})
    assert not k["transitland_ok"] and k["errors"]


def test_feed_list_window_and_registry_inputs(monkeypatch):
    import src.archive as archive
    seen = {}
    monkeypatch.setattr(archive, "latest_commit", lambda repo, until: seen.setdefault("until", until) and "b" * 40)
    monkeypatch.setattr(archive, "_read_feed_regions", lambda commit, repo, out: {
        "fr": [{"name": "a", "type": "http"}], "xx": None})
    before = archive.feed_entries_before("2026-11-30T20:29:00Z")
    assert seen["until"] == "2026-11-23T20:29:00Z" == before["time"]          # seven days earlier, not later
    assert before["entries"] == {"fr_a.gtfs.zip": [{"name": "a", "type": "http"}]}
    assert before["broken_regions"] == ["xx"]

    # The registry lookup gets the IDs of the right registry
    monkeypatch.setattr(archive, "_read_feed_regions", lambda commit, repo, out: {"fr": [
        {"name": "m", "type": "mobility-database", "mdb-id": "mdb-1"},
        {"name": "t", "type": "transitland-atlas", "transitland-atlas-id": "f-t"}]})
    monkeypatch.setattr(archive, "registry_kinds", lambda captured, mdb_ids, atlas_ids: seen.update(
        reg=(captured, mdb_ids, atlas_ids)) or {"mdb_ok": True, "transitland_ok": True,
                                               "mdb": {"mdb-1": "static"}, "transitland": {"f-t": "none"}, "errors": []})
    status = archive.transitous_feed_status("abc", "2026-11-30T20:29:00Z")
    assert seen["reg"] == ("2026-11-30T20:29:00Z", {"mdb-1"}, {"f-t"})
    assert status["files"] == {"fr_m.gtfs.zip": {"transitous_status": "active", "skip_reason": "",
                                                 "source_type": "mobility-database", "registry_id": "mdb-1"}}


def test_mark_unchanged_cases():
    import src.archive as archive
    kinds = {"mdb_ok": True, "transitland_ok": True, "mdb": {},
             "transitland": {"f-hrt": "static", "f-hrt~rt": "none"}}
    hrt = [{"name": "hrt", "type": "transitland-atlas", "transitland-atlas-id": "f-hrt", "skip": True},
           {"name": "hrt", "type": "transitland-atlas", "transitland-atlas-id": "f-hrt~rt"}]
    now = {"registry": kinds, "broken_regions": [], "entries": {"fr_hrt.gtfs.zip": hrt,
                                                                "de_x.gtfs.zip": [{"name": "x", "type": "http", "skip": True}]}}
    before = {"broken_regions": ["de"], "entries": {
        "fr_hrt.gtfs.zip": hrt,
        "fr_removed.gtfs.zip": [{"name": "removed", "type": "http"}],       # active a week ago, gone now
        "de_x.gtfs.zip": [{"name": "x", "type": "http", "skip": True}]}}
    feeds = [{"archive_filename": n, "transitous_status": st} for n, st in
             (("fr_hrt.gtfs.zip", "skipped"), ("fr_removed.gtfs.zip", "not_in_feed_list"), ("de_x.gtfs.zip", "skipped"))]
    archive.mark_unchanged(feeds, now, before)
    # Skipped timetable with an active realtime twin, the same a week ago: unused, may be left out.
    # A source removed in the last week, or a region unreadable a week ago: kept.
    assert [f["unchanged_in_window"] for f in feeds] == [True, False, False]


def test_zenodo_description_states_exclusion():
    from src import zenodo_upload as z
    summ = {"unlisted": 0, "no_license": 0, "feeds": 1, "gtfs": 1, "netex": 0, "countries": 1, "regions": 1, "bbox": None}
    prov = {"variant": "raw", "snapshot_date": "2026-11-30", "source_url": "https://x/", "license_source": "https://x/l"}
    text = str(z.build_metadata({**prov, "files_not_archived": 3, "exclusion": {"applied": True, "reason": "r"}}, summ))
    assert "3 files that Transitous did not use" in text and "No files are left out" not in text
    text = str(z.build_metadata({**prov, "files_not_archived": 0,
                                 "exclusion": {"applied": False, "reason": "the licence list is too old"}}, summ))
    assert "No files are left out, because the licence list is too old" in text


def test_zenodo_description_names_companion_doi():
    from src import zenodo_upload as z
    summ = {"unlisted": 0, "no_license": 0, "feeds": 1, "gtfs": 1, "netex": 0, "countries": 1, "regions": 1, "bbox": None}
    for variant, other in (("raw", "Processed feeds"), ("processed", "Unprocessed source feeds")):
        prov = {"variant": variant, "snapshot_date": "2026-11-30", "source_url": "https://x/", "license_source": "https://x/l"}
        desc = z.build_metadata(prov, summ, "10.5281/zenodo.123")["description"]
        assert (f'<b>{other}</b> (a separate Zenodo record, '
                '<a href="https://doi.org/10.5281/zenodo.123">10.5281/zenodo.123</a>)') in desc
        desc = z.build_metadata(prov, summ)["description"]
        assert f'<b>{other}</b> (a separate Zenodo record; search Zenodo for' in desc
        assert "{companion_record}" not in desc and "Related works" not in desc


def _shard_with_feeds(tmp_path):
    """A stored shard holding one complete feed and one with a row-aligned cut."""
    good, cut = tmp_path / "md_good.gtfs.zip", tmp_path / "gb_cut.gtfs.zip"
    _gtfs(good, [(47.0, 28.8)])
    _gtfs(cut, [(52.0, -1.0)], stop_times=STOP_TIMES[:STOP_TIMES.index("t2,08:01")])
    shard = tmp_path / "feeds_gm.zip"
    with zipfile.ZipFile(shard, "w", zipfile.ZIP_STORED) as zf:
        for p in (good, cut):
            zf.write(p, p.name)
    return shard


def test_coverage_counter_reads_feeds_inside_the_shard(tmp_path):
    from src.archive import CoverageCounter
    shard = _shard_with_feeds(tmp_path)
    counter = CoverageCounter(workers=1, wait_minutes=2)
    counter.submit(shard, "md_good.gtfs.zip")
    counter.submit(shard, "gb_cut.gtfs.zip")
    values, summary = counter.collect(verbose=False)
    assert values == {"md_good.gtfs.zip": 0, "gb_cut.gtfs.zip": 1}
    assert (summary["counted"], summary["not_counted"]) == (2, 0)


def test_coverage_counter_reports_feeds_that_cannot_be_counted(tmp_path):
    # A feed without stop_times.txt finishes with no value: "not countable", not "not counted in time"
    from src.archive import CoverageCounter
    nost = tmp_path / "xx_nost.gtfs.zip"
    _gtfs(nost, [(52.0, -1.0)], stop_times=None)
    shard = tmp_path / "feeds_x.zip"
    with zipfile.ZipFile(shard, "w", zipfile.ZIP_STORED) as zf:
        zf.write(nost, nost.name)
    counter = CoverageCounter(workers=1, wait_minutes=2)
    counter.submit(shard, "xx_nost.gtfs.zip")
    values, summary = counter.collect(verbose=False)
    assert values == {"xx_nost.gtfs.zip": None}
    assert (summary["not_countable"], summary["not_counted"]) == (1, 0)
    assert summary["not_countable_feeds"] == ["xx_nost.gtfs.zip"] and "not_counted_feeds" not in summary


def test_catalog_column_is_appended_last():
    # Readers of catalog.csv by position must not shift
    from src.metadata import CATALOG_COLUMNS
    assert CATALOG_COLUMNS[-1] == "trips_without_stop_times"
    assert CATALOG_COLUMNS[-5:-1] == ["min_lon", "min_lat", "max_lon", "max_lat"]


def test_coverage_counter_stops_at_the_wait_limit(tmp_path):
    # With no time to wait, an unfinished count stays empty instead of delaying the build
    from src.archive import CoverageCounter
    shard = _shard_with_feeds(tmp_path)
    counter = CoverageCounter(workers=1, wait_minutes=0)
    counter.submit(shard, "gb_cut.gtfs.zip")
    values, summary = counter.collect(verbose=False)
    assert values == {"gb_cut.gtfs.zip": None}
    assert summary["not_counted"] == 1
    assert summary["not_counted_feeds"] == ["gb_cut.gtfs.zip"]   # named in datapackage.json


def test_coverage_counter_disabled(tmp_path):
    from src.archive import CoverageCounter
    counter = CoverageCounter(workers=0)
    counter.submit(_shard_with_feeds(tmp_path), "gb_cut.gtfs.zip")
    values, summary = counter.collect(verbose=False)
    assert values == {} and summary["counted"] == 0


def _run_scenario(name, limit_s=4, timeout=60):
    """Run a CoverageCounter failure scenario in its own process; a hang fails the test."""
    import json, os, subprocess, sys
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    import signal
    proc = subprocess.Popen([sys.executable, "-m", "tests.coverage_scenarios", name, str(limit_s)],
                            cwd=root, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                            start_new_session=True)
    try:
        out, err = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        os.killpg(proc.pid, signal.SIGKILL)   # the scenario and its worker processes
        proc.communicate()
        pytest.fail(f"{name}: the build would hang (no exit within {timeout} s)")
    finally:
        try:
            os.killpg(proc.pid, signal.SIGKILL)   # workers left running by a failed scenario
        except (ProcessLookupError, PermissionError):
            pass
    assert proc.returncode == 0, err[-2000:]
    return json.loads(out.strip().splitlines()[-1])


def test_coverage_counter_survives_an_idle_worker_killed():
    # A worker killed while waiting for work leaves the pool's task lock held;
    # collect() and the shutdown must still return within the limit plus the grace time
    r = _run_scenario("killed_idle")
    assert r["collect_seconds"] <= 4 + 10
    assert r["values"] == {"after_kill": None} or r["values"] == {"after_kill": 0}


def test_coverage_counter_survives_a_busy_worker_killed():
    r = _run_scenario("killed_busy")
    assert r["collect_seconds"] <= 4 + 10
    assert r["values"] == {"busy_1": None, "busy_2": None}
    assert r["summary"]["not_counted"] == 2


def test_coverage_counter_stops_a_count_running_at_the_limit():
    r = _run_scenario("running_at_limit")
    assert 3 <= r["collect_seconds"] <= 4 + 10
    assert r["values"] == {"quick": 0, "slow": None}
    assert r["summary"]["not_counted_feeds"] == ["slow"]
