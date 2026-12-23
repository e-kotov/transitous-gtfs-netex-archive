"""--add-description-note: what is sent to Zenodo, and every check that stops it."""

import copy
import itertools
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
            return {"metadata": copy.deepcopy(self.existing_draft), "access": {"record": "public", "files": "restricted"}}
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


def test_existing_draft_that_changes_only_access_is_left_alone():
    z = FakeZenodo(existing_draft=copy.deepcopy(META))   # same metadata; the draft restricts the files
    with pytest.raises(RuntimeError, match="already has an edit draft"):
        z.add_description_note("123", NOTE)
    assert methods(z) == [("GET", "/records/123"), ("GET", "/records/123/draft")]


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

    def fake_note(self, rid, text, dry_run=False, replaces=None):
        seen["auth"] = self.s.headers.get("Authorization")
        seen["dry_run"] = dry_run
        return True
    monkeypatch.setenv("ZENODO_TOKEN", "secret-for-test")
    monkeypatch.setattr(Zenodo, "add_description_note", fake_note)
    monkeypatch.setattr(sys, "argv", ["zenodo_upload", "--add-description-note", "123", str(note), "--dry-run"])
    zenodo_upload.main()
    assert seen == {"auth": None, "dry_run": True}


AFFILIATION = {"id": "01k97gp34", "name": "TU Dortmund University",
               "identifiers": [{"identifier": "01k97gp34", "scheme": "ror"}]}
META_WITH_AFFILIATION = dict(META, creators=[{"person_or_org": {"name": "A"}},
                                             {"person_or_org": {"name": "B"}, "affiliations": [AFFILIATION]}],
                             contributors=[{"person_or_org": {"name": "C"}, "affiliations": [AFFILIATION]}])


class VocabularyZenodo(FakeZenodo):
    """Like Zenodo (seen on the sandbox, December 2026): it returns a vocabulary affiliation with its
    `identifiers`, rejects that key on update, and fills it in again from the `id`."""

    def _call(self, method, path, retries=5, **kw):
        if method != "PUT":
            return super()._call(method, path, retries, **kw)
        self.calls.append((method, path, kw.get("json")))
        sent = copy.deepcopy(kw["json"]["metadata"])
        errors = []
        for role in ("creators", "contributors"):
            for i, person in enumerate(sent.get(role, [])):
                for j, aff in enumerate(person.get("affiliations", [])):
                    if "identifiers" in aff:
                        errors.append({"field": f"metadata.{role}.{i}.affiliations.{j}.identifiers",
                                       "messages": ["Unknown field."]})
                    elif aff.get("id") == AFFILIATION["id"]:
                        aff.update(AFFILIATION)
        if errors:   # Zenodo saves the draft without the rejected people
            sent = {k: v for k, v in sent.items() if k not in ("creators", "contributors")}
        self.saved = sent
        return {"metadata": copy.deepcopy(sent), **({"errors": errors} if errors else {})}


def test_vocabulary_affiliations_survive_the_edit():
    z = VocabularyZenodo(meta=META_WITH_AFFILIATION)
    assert z.add_description_note("123", NOTE)
    put = next(body for m, _, body in z.calls if m == "PUT")["metadata"]
    assert put["creators"][1]["affiliations"] == [{"id": "01k97gp34", "name": "TU Dortmund University"}]
    assert put["contributors"][0]["affiliations"] == [{"id": "01k97gp34", "name": "TU Dortmund University"}]
    assert put["creators"][0] == {"person_or_org": {"name": "A"}}
    assert z.published == dict(META_WITH_AFFILIATION, description=NOTE + "\n" + META["description"])


NEW_NOTE = "<p><b>Known problem.</b> Feed x is cut. See version y.</p>"


def test_replacing_a_note_keeps_the_rest_of_the_description():
    z = FakeZenodo(meta=dict(META, description=NOTE + "\n<p>Old text.</p>"))
    assert z.add_description_note("123", NEW_NOTE + "\n", replaces=NOTE + "\n")
    assert z.published == dict(META, description=NEW_NOTE + "\n<p>Old text.</p>")


@pytest.mark.parametrize("description", ["<p>Old text.</p>", "<p>Old text.</p>" + NOTE, NOTE + NOTE])
def test_replacing_needs_exactly_one_note_at_the_start(description):
    z = FakeZenodo(meta=dict(META, description=description))
    with pytest.raises(RuntimeError, match="does not start with the note to replace"):
        z.add_description_note("123", NEW_NOTE, replaces=NOTE)
    assert [c[0] for c in z.calls] == ["GET"]


@pytest.mark.parametrize("old, new", [(NOTE + NEW_NOTE, NOTE), (NOTE, NOTE + NEW_NOTE), (NOTE, NOTE), (NOTE, " \n"),
                                      ("", NOTE)])
def test_replacing_refuses_empty_notes_and_notes_that_begin_alike(old, new):
    z = FakeZenodo(meta=dict(META, description=NOTE + "\n<p>Old text.</p>"))
    with pytest.raises(RuntimeError, match="neither may begin"):
        z.add_description_note("123", new, replaces=old)
    assert [c[0] for c in z.calls] == ["GET"]


def test_replacing_never_loses_text_in_any_combination():
    texts = ["".join(t) for n in range(5) for t in itertools.product("ab\n", repeat=n)]
    notes = [t for t in texts if len(t) <= 3]
    replaced = 0
    for old_note, new_note in itertools.product(notes, repeat=2):
        for description in texts:
            z = FakeZenodo(meta={"description": description})
            try:
                changed = z.add_description_note("123", new_note, replaces=old_note)
            except RuntimeError:
                assert [c[0] for c in z.calls] == ["GET"]
                continue
            after = z.published["description"]
            if changed:
                assert description.startswith(old_note.strip())
                assert after == new_note.strip() + description[len(old_note.strip()):]
                replaced += 1
            else:
                assert after == description and after.startswith(new_note.strip()) and new_note.strip()
            z.calls.clear()
            assert not z.add_description_note("123", new_note, replaces=old_note)   # a second run changes nothing
            assert z.published["description"] == after and [c[0] for c in z.calls] == ["GET"]
    assert replaced > 100


@pytest.mark.parametrize("description", [NOTE + "\n<p>Old text.</p>" + NEW_NOTE, NEW_NOTE + "\n<p>Old text.</p>" + NOTE])
def test_replacing_refuses_when_both_notes_are_there(description):
    z = FakeZenodo(meta=dict(META, description=description))
    with pytest.raises(RuntimeError, match="a second time"):
        z.add_description_note("123", NEW_NOTE, replaces=NOTE)
    assert [c[0] for c in z.calls] == ["GET"]


def test_replaced_note_must_name_its_record(monkeypatch, tmp_path):
    for name in ("123-x.html", "456-old.html"):
        (tmp_path / name).write_text(NOTE)
    monkeypatch.setattr(sys, "argv", ["zenodo_upload", "--add-description-note", "123", str(tmp_path / "123-x.html"),
                                      "--replaces", str(tmp_path / "456-old.html"), "--dry-run"])
    with pytest.raises(SystemExit) as e:
        zenodo_upload.main()
    assert "123-" in str(e.value.code)
