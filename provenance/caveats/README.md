# Caveats for published versions

Notes added to the Zenodo description of a published version after publication, when a problem
in the archived data becomes known. The files of a published version are not changed. Each note
file is named after its record (`RECORD_ID-topic.html`); the command and the workflow refuse a note
whose name does not start with the record ID given.

| File | Record | Problem |
|---|---|---|
| `24860758-gb-bods.html` | 24860758 (unprocessed, 2026-12-05) | Great Britain BODS feed: `stop_times.txt` and `shapes.txt` cut at about 6 GB by the publisher |
| `24858425-gb-bods.html` | 24858425 (processed, 2026-12-05) | the same feed after Transitous processing |
| `24847192-fr-normandy.html` | 24847192 (processed, 2026-03-02) | Normandy feed (`fr_base-de-donnees-multimodale-des-reseaux-de-transport-public-normands`): 28,327 of 70,844 trips (40.0%) have no stop times (probable cut inside `ATOUMOD006`) |

## Dry run (safe at any time)

    uv run python -m src.zenodo_upload --add-description-note RECORD_ID provenance/caveats/RECORD_ID-topic.html --dry-run

reads the public record with one GET request, sends no token, prints the description before and
after, and changes nothing. The workflow `.github/workflows/zenodo-caveat.yml` does the same by default.

## Correcting a note

Move the published note to `superseded/RECORD_ID-topic-DATE.html`, write the corrected one under the
old name, and add `--replaces provenance/caveats/superseded/RECORD_ID-topic-DATE.html` (in the workflow:
`replaces_file`). The command stops unless the description starts with exactly that earlier note.
Neither note may begin with the other.

## After a change to the apply path: rehearse on the Zenodo sandbox

The apply path (edit draft, update, publish) was rehearsed on the sandbox on 19 December 2026 and has
since run on production records. After a change to it, rehearse again:

1. **What is needed:**
   - a personal access token of a **sandbox.zenodo.org** account (not the production token), with the
     scopes `deposit:write` and `deposit:actions`;
   - a **published** sandbox record owned by that account, for example the CI test record;
   - a note file named after that record, kept outside the repository, e.g. `/tmp/SANDBOX_ID-rehearsal.html`.
   Run locally with the token only in the environment. Do not set the repository variable `ZENODO_SANDBOX`:
   the archive workflow reads it too.
2. Save the record before: `curl -s -H 'Accept: application/vnd.inveniordm.v1+json' https://sandbox.zenodo.org/api/records/SANDBOX_ID > before.json`.
3. `ZENODO_TOKEN=… uv run python -m src.zenodo_upload --sandbox --add-description-note SANDBOX_ID /tmp/SANDBOX_ID-rehearsal.html --dry-run`,
   then the same command without `--dry-run`.
4. Save the record after (as in step 2, `after.json`) and compare: only `metadata.description`, `updated`
   and `revision_id` may differ; files, DOI, access and every other metadata field must be unchanged.
5. Run the dry run again: it must report that the note is already there (Zenodo stored the HTML unchanged).
6. Also try it once with an edit draft left open in the web form: the command must refuse and change nothing.

## Applying to a production record

Nobody may edit the record on zenodo.org while the workflow runs: a change saved in that moment would be lost.

Start one workflow run at a time and wait for it to finish: the workflow shares the archive's concurrency
group, which keeps only one waiting run, so a second dispatch replaces the waiting one and could displace
a scheduled archive run (the 2nd of each month, 03:00 UTC). Run the dry run, then apply with dry run
unticked, then run the dry run again: it must report that the note is already there; if it does not, do
not apply it a second time. The same edit can be made by hand on zenodo.org (Edit, Description, Publish).
