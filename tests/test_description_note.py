"""--add-description-note: what is sent to Zenodo, and that a dry run sends nothing but a GET."""

import pytest

from src.zenodo_upload import Zenodo

NOTE = "<p><b>Known problem.</b> Feed x is cut.</p>"


class FakeZenodo(Zenodo):
    def __init__(self, description):
        super().__init__("https://sandbox.example", "")
        self.description, self.calls = description, []

    def _call(self, method, path, retries=5, **kw):
        self.calls.append((method, path, kw.get("json")))
        if method == "GET" or (method == "POST" and path.endswith("/draft")):
            return {"metadata": {"title": "T", "description": self.description},
                    "access": {"record": "public", "files": "public"}, "pids": {"doi": {}}}
        return {}


def test_dry_run_only_reads(capsys):
    z = FakeZenodo("<p>Old text.</p>")
    assert z.add_description_note("123", NOTE + "\n", dry_run=True)
    assert [c[0] for c in z.calls] == ["GET"]
    out = capsys.readouterr().out
    assert "<p>Old text.</p>" in out and NOTE + "\n<p>Old text.</p>" in out and "nothing was changed" in out


def test_note_is_prepended_and_published():
    z = FakeZenodo("<p>Old text.</p>")
    assert z.add_description_note("123", NOTE)
    assert [(m, p) for m, p, _ in z.calls] == [
        ("GET", "/records/123"), ("POST", "/records/123/draft"), ("PUT", "/records/123/draft"),
        ("POST", "/records/123/draft/actions/publish")]
    sent = z.calls[2][2]
    assert sent["metadata"]["description"] == NOTE + "\n<p>Old text.</p>"
    assert sent["access"] == {"record": "public", "files": "public"}


def test_note_already_present_changes_nothing():
    z = FakeZenodo(NOTE + "\n<p>Old text.</p>")
    assert not z.add_description_note("123", NOTE)
    assert [c[0] for c in z.calls] == ["GET"]


def test_failed_edit_discards_the_draft():
    class Failing(FakeZenodo):
        def publish(self, rid):
            raise RuntimeError("HTTP 500")
    z = Failing("<p>Old text.</p>")
    with pytest.raises(RuntimeError):
        z.add_description_note("123", NOTE)
    assert ("DELETE", "/records/123/draft", None) in z.calls


def test_dry_run_is_refused_for_uploads(monkeypatch, tmp_path):
    # An upload must never take --dry-run as "do nothing" and then publish
    import sys
    from src import zenodo_upload
    monkeypatch.setattr(sys, "argv", ["zenodo_upload", str(tmp_path), "--publish", "--dry-run"])
    with pytest.raises(SystemExit) as e:
        zenodo_upload.main()
    assert e.value.code == 2
