"""--add-description-note: what is sent to Zenodo, and every check that stops it."""

import copy
import sys

import pytest

from src import zenodo_upload
from src.zenodo_upload import Zenodo

NOTE = "<p><b>Known problem.</b> Feed x is cut.</p>"
META = {"title": "T", "description": "<p>Old text.</p>", "subjects": [{"subject": "GTFS"}]}


class FakeZenodo(Zenodo):
    """Answers like Zenodo: GET record, GET/POST/PUT draft, publish, DELETE draft."""

    def __init__(self, meta=META, existing_draft=None, put_errors=None, put_drops=()):
        super().__init__("https://sandbox.example", "")
        self.published = copy.deepcopy(meta)
        self.existing_draft, self.put_errors, self.put_drops = existing_draft, put_errors, put_drops
        self.calls = []

    def _call(self, method, path, retries=5, **kw):
        self.calls.append((method, path, kw.get("json")))
        if method == "GET" and path.endswith("/draft"):
            if self.existing_draft is None:
                raise RuntimeError(f"GET {path}: HTTP 404: no draft")
            return {"metadata": copy.deepcopy(self.existing_draft)}
        if method == "GET":
            return {"metadata": copy.deepcopy(self.published)}
        if method == "POST" and path.endswith("/draft"):
            return {"metadata": copy.deepcopy(self.existing_draft or self.published),
                    "access": {"record": "public", "files": "public"}, "pids": {"doi": {}}}
        if method == "PUT":
            saved = {k: v for k, v in kw["json"]["metadata"].items() if k not in self.put_drops}
            self.saved = saved
            return {"metadata": copy.deepcopy(saved), **({"errors": self.put_errors} if self.put_errors else {})}
        if path.endswith("/actions/publish"):
            self.published = copy.deepcopy(self.saved)
        return {}


def methods(z):
    return [(m, p) for m, p, _ in z.calls]


def test_dry_run_only_reads(capsys):
    z = FakeZenodo()
    assert z.add_description_note("123", NOTE + "\n", dry_run=True)
    assert [c[0] for c in z.calls] == ["GET"]
    out = capsys.readouterr().out
    assert "<p>Old text.</p>" in out and NOTE + "\n<p>Old text.</p>" in out and "nothing was changed" in out


def test_note_is_prepended_and_published():
    z = FakeZenodo()
    assert z.add_description_note("123", NOTE)
    assert methods(z) == [
        ("GET", "/records/123"), ("GET", "/records/123/draft"), ("POST", "/records/123/draft"),
        ("PUT", "/records/123/draft"), ("POST", "/records/123/draft/actions/publish"), ("GET", "/records/123")]
    sent = z.calls[3][2]
    assert sent["metadata"] == dict(META, description=NOTE + "\n<p>Old text.</p>")
    assert sent["access"] == {"record": "public", "files": "public"}


def test_note_already_present_changes_nothing():
    z = FakeZenodo(meta=dict(META, description=NOTE + "\n<p>Old text.</p>"))
    assert not z.add_description_note("123", NOTE)
    assert [c[0] for c in z.calls] == ["GET"]


def test_failed_edit_discards_the_draft():
    class Failing(FakeZenodo):
        def publish(self, rid):
            raise RuntimeError("HTTP 500")
    z = Failing()
    with pytest.raises(RuntimeError):
        z.add_description_note("123", NOTE)
    assert ("DELETE", "/records/123/draft", None) in z.calls


def test_update_errors_stop_before_publishing():
    # Zenodo saves only valid fields and lists the others in "errors" of a 200 answer
    z = FakeZenodo(put_errors=[{"field": "metadata.subjects", "messages": ["invalid"]}])
    with pytest.raises(RuntimeError, match="errors"):
        z.add_description_note("123", NOTE)
    assert ("POST", "/records/123/draft/actions/publish") not in methods(z)
    assert ("DELETE", "/records/123/draft") in methods(z)


def test_dropped_field_stops_before_publishing():
    z = FakeZenodo(put_drops=("subjects",))
    with pytest.raises(RuntimeError, match="subjects"):
        z.add_description_note("123", NOTE)
    assert ("POST", "/records/123/draft/actions/publish") not in methods(z)
    assert ("DELETE", "/records/123/draft") in methods(z)
    assert z.published == META


def test_existing_draft_with_other_changes_is_left_alone():
    z = FakeZenodo(existing_draft=dict(META, title="Someone's unpublished edit"))
    with pytest.raises(RuntimeError, match="already has an edit draft"):
        z.add_description_note("123", NOTE)
    assert methods(z) == [("GET", "/records/123"), ("GET", "/records/123/draft")]   # no POST, PUT or DELETE


def test_existing_draft_without_changes_is_used():
    z = FakeZenodo(existing_draft=copy.deepcopy(META))
    assert z.add_description_note("123", NOTE)
    assert z.published["description"] == NOTE + "\n<p>Old text.</p>"


def test_dry_run_is_refused_for_uploads(monkeypatch, tmp_path):
    # An upload must never take --dry-run as "do nothing" and then publish
    monkeypatch.setattr(sys, "argv", ["zenodo_upload", str(tmp_path), "--publish", "--dry-run"])
    with pytest.raises(SystemExit) as e:
        zenodo_upload.main()
    assert e.value.code == 2


def test_note_file_must_name_its_record(monkeypatch, tmp_path):
    note = tmp_path / "24858425-gb-bods.html"
    note.write_text(NOTE)
    monkeypatch.setattr(sys, "argv", ["zenodo_upload", "--add-description-note", "24860758", str(note), "--dry-run"])
    with pytest.raises(SystemExit) as e:
        zenodo_upload.main()
    assert "24860758-" in str(e.value.code)


def test_dry_run_never_sends_the_token(monkeypatch, tmp_path):
    note = tmp_path / "123-x.html"
    note.write_text(NOTE)
    seen = {}

    def fake_note(self, rid, text, dry_run=False):
        seen["auth"] = self.s.headers.get("Authorization")
        seen["dry_run"] = dry_run
        return True
    monkeypatch.setenv("ZENODO_TOKEN", "secret-for-test")
    monkeypatch.setattr(Zenodo, "add_description_note", fake_note)
    monkeypatch.setattr(sys, "argv", ["zenodo_upload", "--add-description-note", "123", str(note), "--dry-run"])
    zenodo_upload.main()
    assert seen == {"auth": None, "dry_run": True}
